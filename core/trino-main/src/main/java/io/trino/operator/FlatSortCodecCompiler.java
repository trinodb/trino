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
package io.trino.operator;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.airlift.log.Logger;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.operator.FlatSortKeyLayout.KeyField;
import io.trino.operator.FlatSortKeyLayout.KeyKind;
import io.trino.operator.FlatSortKeyLayout.KeySegment;
import io.trino.operator.FlatSortKeyLayout.SortKey;
import io.trino.operator.FlatSortPackedValues.ElementKind;
import io.trino.operator.FlatSortRowLayout.Column;
import io.trino.operator.FlatSortRowLayout.ColumnKind;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodHandles.Lookup;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.FlatSortEntries.CHUNK_SHIFT;
import static io.trino.operator.FlatSortRowLayout.HAS_NULLS;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_ARRAY_ROW_VALID;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_BYTES;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_SHARED_STRINGS;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_VALID;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_VALUES;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Objects.requireNonNull;

/**
 * Generates the {@link FlatSortCodec} of a sort specification (types, sort channels, sort orders), one hidden class
 * per specification, cached, with companion classes when the class compiler splits a very wide codec. Each column's
 * measure, ingest and gather loop, each first-segment key field and each prefix segment encoder is its own method, so a
 * wide row does not become one method too large for the JIT, and every type operator is bound as a constant, so its
 * call inlines. The column measure and ingest loops are called through method handles rather than from one generated
 * method, because the JIT inlines every loop into a method that calls them all, and that fused method ingests a wide
 * page markedly slower, by a different amount in each JVM. They are public because they are looked up by name: the
 * class compiler keeps public methods in the primary class when it splits a codec, but may move private ones into a
 * companion class.
 * <p>
 * The generated loops never meet a reference to a shared string: a page stored that way skips the measure and ingest
 * loops of the column, and the gather method of a column with references hands the whole tile to
 * {@link FlatSortSharedStrings#gatherStrings}.
 */
public final class FlatSortCodecCompiler
{
    private static final Logger log = Logger.get(FlatSortCodecCompiler.class);

    // the generated codec is defined in another package, so it calls the package-private helpers through these handles
    private static final MethodHandle GET_LONG = methodHandle(FlatSortRowLayout.class, "getLong", long.class, byte[].class, int.class);
    private static final MethodHandle SET_LONG = methodHandle(FlatSortRowLayout.class, "setLong", void.class, byte[].class, int.class, long.class);
    private static final MethodHandle GET_INT = methodHandle(FlatSortRowLayout.class, "getInt", int.class, byte[].class, int.class);
    private static final MethodHandle SET_INT = methodHandle(FlatSortRowLayout.class, "setInt", void.class, byte[].class, int.class, int.class);
    private static final MethodHandle IS_NULL = methodHandle(FlatSortRowLayout.class, "isNull", boolean.class, byte[].class, int.class, int.class);
    private static final MethodHandle SET_NULL = methodHandle(FlatSortRowLayout.class, "setNull", void.class, byte[].class, int.class, int.class);
    private static final MethodHandle NEXT_UNSET = methodHandle(FlatSortRowLayout.class, "nextUnset", int.class, long[].class, int.class, int.class, int.class);
    private static final MethodHandle STRING_LENGTH = methodHandle(FlatSortRowLayout.class, "stringLength", int.class, byte[].class, int.class);
    private static final MethodHandle STRING_SLOT_VARIABLE_BYTES = methodHandle(FlatSortRowLayout.class, "stringSlotVariableBytes", int.class, byte[].class, int.class);
    private static final MethodHandle STRING_BLOCK_VARIABLE_BYTES = methodHandle(FlatSortRowLayout.class, "stringBlockVariableBytes", int.class, VariableWidthBlock.class, int.class);
    private static final MethodHandle WRITE_STRING = methodHandle(
            FlatSortRowLayout.class,
            "writeString",
            int.class,
            VariableWidthBlock.class,
            int.class,
            byte[].class,
            int.class,
            byte[][].class,
            int[].class,
            int.class);
    private static final MethodHandle MEASURE_STRINGS = methodHandle(FlatSortRowLayout.class, "measureStrings", void.class, Block.class, VariableWidthBlock.class, boolean.class, int.class, int[].class);
    private static final MethodHandle INGEST_STRINGS = methodHandle(
            FlatSortRowLayout.class,
            "ingestStrings",
            long.class,
            Block.class,
            VariableWidthBlock.class,
            boolean.class,
            int.class,
            byte[][].class,
            int.class,
            int.class,
            int.class,
            int.class,
            int.class,
            int.class,
            int.class,
            byte[][].class,
            int[].class);
    private static final MethodHandle COMPARE_STRINGS = methodHandle(
            FlatSortRowLayout.class,
            "compareStrings",
            long.class,
            byte[].class,
            int.class,
            byte[].class,
            int.class,
            byte[].class,
            int.class,
            byte[].class,
            int.class);
    private static final MethodHandle COPY_STRING = methodHandle(FlatSortRowLayout.class, "copyString", int.class, byte[].class, int.class, int.class, byte[].class, int.class, byte[].class, int.class);
    private static final MethodHandle GATHER_SHARED_STRINGS = methodHandle(
            FlatSortSharedStrings.class,
            "gatherStrings",
            void.class,
            Object[].class,
            int.class,
            int.class,
            int[].class,
            int[].class,
            int.class,
            byte[][].class,
            byte[][].class,
            int[].class,
            int.class,
            int.class,
            int.class);
    private static final MethodHandle SET_PACKED_HEADER = methodHandle(FlatSortRowLayout.class, "setPackedHeader", void.class, byte[].class, int.class, int.class, boolean.class);
    private static final MethodHandle PACKED_HAS_NULL = methodHandle(FlatSortRowLayout.class, "packedHasNull", boolean.class, byte[].class, int.class);
    private static final MethodHandle PACKED_LENGTH = methodHandle(FlatSortRowLayout.class, "packedLength", int.class, byte[].class, int.class);
    private static final MethodHandle ENSURE_BYTE_CAPACITY = methodHandle(FlatSortRowLayout.class, "ensureByteCapacity", byte[].class, byte[].class, int.class);
    private static final MethodHandle ENSURE_SHORT_CAPACITY = methodHandle(FlatSortRowLayout.class, "ensureShortCapacity", short[].class, short[].class, int.class);
    private static final MethodHandle ENSURE_INT_CAPACITY = methodHandle(FlatSortRowLayout.class, "ensureIntCapacity", int[].class, int[].class, int.class);
    private static final MethodHandle ENSURE_LONG_CAPACITY = methodHandle(FlatSortRowLayout.class, "ensureLongCapacity", long[].class, long[].class, int.class);
    private static final MethodHandle ENSURE_VALID_CAPACITY = methodHandle(FlatSortRowLayout.class, "ensureValidCapacity", long[].class, long[].class, int.class);

    private static final MethodHandle NULL_BITMAP_BYTES = methodHandle(FlatSortPackedValues.class, "nullBitmapBytes", int.class, int.class);
    private static final MethodHandle HAS_NULL_ELEMENTS = methodHandle(
            FlatSortPackedValues.class,
            "hasNull",
            boolean.class,
            long[].class,
            int.class,
            Block.class,
            boolean.class,
            Block.class,
            boolean.class,
            int.class,
            int.class,
            int.class);
    private static final MethodHandle STRING_BYTES = methodHandle(
            FlatSortPackedValues.class,
            "stringBytes",
            int.class,
            VariableWidthBlock.class,
            Block.class,
            boolean.class,
            Block.class,
            boolean.class,
            int.class,
            int.class,
            int.class);
    private static final MethodHandle WRITE_NULLS = methodHandle(
            FlatSortPackedValues.class,
            "writeNulls",
            void.class,
            long[].class,
            int.class,
            Block.class,
            boolean.class,
            int.class,
            int.class,
            byte[].class,
            int.class);
    private static final MethodHandle WRITE_BYTES = writeRunHandle("writeBytes", ByteArrayBlock.class);
    private static final MethodHandle WRITE_SHORTS = writeRunHandle("writeShorts", ShortArrayBlock.class);
    private static final MethodHandle WRITE_INTS = writeRunHandle("writeInts", IntArrayBlock.class);
    private static final MethodHandle WRITE_LONGS = writeRunHandle("writeLongs", LongArrayBlock.class);
    private static final MethodHandle WRITE_INT128S = writeRunHandle("writeInt128s", Int128ArrayBlock.class);
    private static final MethodHandle WRITE_STRINGS = writeRunHandle("writeStrings", VariableWidthBlock.class);
    private static final MethodHandle READ_NULLS = methodHandle(FlatSortPackedValues.class, "readNulls", void.class, byte[].class, int.class, int.class, long[].class, int.class);
    private static final MethodHandle READ_BYTES = methodHandle(FlatSortPackedValues.class, "readBytes", int.class, byte[].class, int.class, int.class, byte[].class, int.class);
    private static final MethodHandle READ_SHORTS = methodHandle(FlatSortPackedValues.class, "readShorts", int.class, byte[].class, int.class, int.class, short[].class, int.class);
    private static final MethodHandle READ_INTS = methodHandle(FlatSortPackedValues.class, "readInts", int.class, byte[].class, int.class, int.class, int[].class, int.class);
    private static final MethodHandle READ_LONGS = methodHandle(FlatSortPackedValues.class, "readLongs", int.class, byte[].class, int.class, int.class, long[].class, int.class);
    private static final MethodHandle READ_INT128S = methodHandle(FlatSortPackedValues.class, "readInt128s", int.class, byte[].class, int.class, int.class, long[].class, int.class);
    private static final MethodHandle READ_STRINGS = methodHandle(FlatSortPackedValues.class, "readStrings", int.class, byte[].class, int.class, int.class, int[].class, byte[].class, int.class);

    private static final MethodHandle ENCODE_STRING = methodHandle(
            FlatSortKeyLayout.class,
            "encodeString",
            void.class,
            VariableWidthBlock.class,
            int.class,
            int.class,
            boolean.class,
            boolean.class,
            long[].class,
            int.class);
    private static final MethodHandle ENCODE_NULL_STRING = methodHandle(FlatSortKeyLayout.class, "encodeNullString", void.class, boolean.class, long[].class, int.class);
    private static final MethodHandle ENCODE_FIELD = methodHandle(
            FlatSortKeyLayout.class,
            "encodeField",
            void.class,
            long[].class,
            int.class,
            long.class,
            long.class,
            int.class,
            long.class,
            int.class,
            int.class,
            long.class,
            long.class,
            int.class,
            long.class);
    private static final MethodHandle ENCODE_NULL_FIELD = methodHandle(FlatSortKeyLayout.class, "encodeNullField", void.class, long[].class, int.class, long.class, long.class);
    private static final MethodHandle COMPARE_NULLS = methodHandle(FlatSortKeyLayout.class, "compareNulls", int.class, boolean.class, boolean.class, boolean.class);

    private static final MethodHandle WORD_INDEX = methodHandle(FlatSortEntries.class, "wordIndex", int.class, int.class);
    private static final MethodHandle RESET_KEY = methodHandle(FlatSortEntries.class, "resetKey", int.class, long[].class, int.class);

    private static final MethodHandle NO_PREFIX_SEGMENT = methodHandle(FlatSortCodecCompiler.class, "noPrefixSegment", IllegalArgumentException.class, int.class);

    private static final MethodType MEASURE_COLUMN_TYPE = methodType(void.class, Block.class, int.class, byte[][].class, int.class, int[].class);
    private static final MethodType INGEST_COLUMN_TYPE = methodType(long.class, Block.class, int.class, byte[][].class, int.class, byte[][].class, int[].class);

    private final TypeOperators typeOperators;
    private final NonEvictableLoadingCache<CacheKey, Optional<CompiledSort>> compiledSorts;

    /**
     * A sort specification ready for a {@link FlatSortBuffer}: its row layout, key segments, generated codec, the
     * measure loop of every variable-width column in {@link FlatSortRowLayout#variableColumns()} order, and the ingest
     * loop of every column in column order. Adding a page takes two passes. A measure loop is a
     * {@link #MEASURE_COLUMN_TYPE} handle, {@code (block, positionCount, slabs, firstRow, rowSizes)}, that adds the bytes
     * each value of the column takes in its row's variable-width region to {@code rowSizes}; a packed column's loop
     * also writes the count, null flag and string byte counts into its slots. Once the regions are allocated, an ingest
     * loop is a {@link #INGEST_COLUMN_TYPE} handle, {@code (block, positionCount, slabs, firstRow, rowChunks,
     * rowCursors)}, that copies the column of a page into its slots, writes the bytes of a variable-width column at the
     * cursor of each row's region and moves the cursor past them, and returns the variable-width bytes of its values,
     * which size the output pages: the bytes of every string, including a short string kept in its slot, of packed
     * values, and of the variable parts of generic values.
     */
    public static final class CompiledSort
    {
        private final FlatSortRowLayout rowLayout;
        private final FlatSortKeyLayout keyLayout;
        private final FlatSortCodec codec;
        private final List<MethodHandle> measureColumns;
        private final List<MethodHandle> ingestColumns;

        CompiledSort(FlatSortRowLayout rowLayout, FlatSortKeyLayout keyLayout, FlatSortCodec codec, List<MethodHandle> measureColumns, List<MethodHandle> ingestColumns)
        {
            this.rowLayout = requireNonNull(rowLayout, "rowLayout is null");
            this.keyLayout = requireNonNull(keyLayout, "keyLayout is null");
            this.codec = requireNonNull(codec, "codec is null");
            this.measureColumns = ImmutableList.copyOf(measureColumns);
            this.ingestColumns = ImmutableList.copyOf(ingestColumns);
            checkArgument(
                    measureColumns.size() == rowLayout.variableColumns().size(),
                    "expected a measure loop for each of the %s variable-width columns, got %s",
                    rowLayout.variableColumns().size(),
                    measureColumns.size());
            checkArgument(
                    ingestColumns.size() == rowLayout.columns().size(),
                    "expected an ingest loop for each of the %s columns, got %s",
                    rowLayout.columns().size(),
                    ingestColumns.size());
        }

        FlatSortRowLayout rowLayout()
        {
            return rowLayout;
        }

        FlatSortKeyLayout keyLayout()
        {
            return keyLayout;
        }

        FlatSortCodec codec()
        {
            return codec;
        }

        List<MethodHandle> measureColumns()
        {
            return measureColumns;
        }

        List<MethodHandle> ingestColumns()
        {
            return ingestColumns;
        }
    }

    private record CacheKey(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        private CacheKey
        {
            types = ImmutableList.copyOf(types);
            sortChannels = ImmutableList.copyOf(sortChannels);
            sortOrders = ImmutableList.copyOf(sortOrders);
            checkArgument(sortChannels.size() == sortOrders.size(), "sortChannels and sortOrders differ in size: %s and %s", sortChannels.size(), sortOrders.size());
        }
    }

    @Inject
    public FlatSortCodecCompiler(TypeOperators typeOperators)
    {
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.compiledSorts = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000),
                CacheLoader.from(this::compileSort));
    }

    @Managed
    @Nested
    public CacheStatsMBean getCompiledSortsStats()
    {
        return new CacheStatsMBean(compiledSorts);
    }

    /**
     * The compiled specification, or empty when a sort key is a ROW or ARRAY or the codec cannot be generated, so the
     * rows must be sorted another way.
     */
    public Optional<CompiledSort> compile(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        // a ROW or ARRAY key is compared by reading each value back into a block, which allocates on every comparison
        if (sortChannels.stream().map(types::get).anyMatch(type -> type instanceof RowType || type instanceof ArrayType)) {
            return Optional.empty();
        }
        return compiledSorts.getUnchecked(new CacheKey(types, sortChannels, sortOrders));
    }

    private Optional<CompiledSort> compileSort(CacheKey key)
    {
        try {
            FlatSortRowLayout rowLayout = new FlatSortRowLayout(key.types(), key.sortChannels());
            FlatSortKeyLayout keyLayout = new FlatSortKeyLayout(key.types(), key.sortChannels(), key.sortOrders(), typeOperators);
            Class<? extends FlatSortCodec> codecClass = defineHiddenClassUnit(new CodecGenerator(rowLayout, keyLayout, typeOperators).generate(), FlatSortCodec.class);
            FlatSortCodec codec = codecClass.getConstructor().newInstance();
            Lookup lookup = MethodHandles.publicLookup();
            ImmutableList.Builder<MethodHandle> measureColumns = ImmutableList.builder();
            for (Column column : rowLayout.variableColumns()) {
                measureColumns.add(lookup.findStatic(codecClass, measureColumnName(column), MEASURE_COLUMN_TYPE));
            }
            ImmutableList.Builder<MethodHandle> ingestColumns = ImmutableList.builder();
            for (Column column : rowLayout.columns()) {
                ingestColumns.add(lookup.findStatic(codecClass, ingestColumnName(column), INGEST_COLUMN_TYPE));
            }
            return Optional.of(new CompiledSort(rowLayout, keyLayout, codec, measureColumns.build(), ingestColumns.build()));
        }
        catch (Throwable e) {
            // a JVM error, such as running out of memory, may not happen again, so it must not be cached as a fallback
            if (e instanceof VirtualMachineError error) {
                throw error;
            }
            log.error(e, "Error compiling flat sort codec for types %s, channels %s, orders %s", key.types(), key.sortChannels(), key.sortOrders());
            return Optional.empty();
        }
    }

    private static final class CodecGenerator
    {
        private final FlatSortRowLayout rowLayout;
        private final FlatSortKeyLayout keyLayout;
        private final TypeOperators typeOperators;
        private final ClassDefinition definition;

        private CodecGenerator(FlatSortRowLayout rowLayout, FlatSortKeyLayout keyLayout, TypeOperators typeOperators)
        {
            this.rowLayout = requireNonNull(rowLayout, "rowLayout is null");
            this.keyLayout = requireNonNull(keyLayout, "keyLayout is null");
            this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
            this.definition = ClassDefinition.define(makeClassDesc("FlatSortCodec"))
                    .access(PUBLIC, FINAL)
                    .addInterface(FlatSortCodec.class);
        }

        public CompiledUnit generate()
        {
            definition.defaultConstructor().access(PUBLIC);
            for (Column column : rowLayout.variableColumns()) {
                generateMeasureColumn(column);
            }
            for (Column column : rowLayout.columns()) {
                generateIngestColumn(column);
            }
            generateEncodeFirstSegment();
            generateEncodePrefixSegment();
            generateCompareRows();
            generateGatherTile();
            return compileHiddenClassUnit(definition.build());
        }

        // ingest

        /**
         * The loop over the positions of a column's block that the measure and ingest methods share. The block is the
         * column's channel; a nested field is read from the field blocks of its enclosing rows, where the field of a null
         * row is null (an invariant of {@link RowBlock}), so the field's own null check covers its rows. {@code loop}
         * starts by declaring the position in each enclosing row block, then {@code valuePosition}, the position in the
         * column's value block.
         */
        private record ColumnLoop(List<RowLevel> rowLevels, BlockAccess access, Variable position, CodeBlock.Builder loop, Variable valuePosition) {}

        private ColumnLoop declareColumnLoop(CodeBlock.Builder body, Parameter block, Column column)
        {
            List<Column> enclosingRows = rowLayout.enclosingRows(column);
            List<RowLevel> rowLevels = new ArrayList<>();
            BytecodeExpression columnBlock = block;
            for (int level = 0; level < enclosingRows.size(); level++) {
                RowLevel rowLevel = declareRowLevel(body, columnBlock, level);
                rowLevels.add(rowLevel);
                // the field of this row that is, or encloses, the column
                int field = column.field();
                if (level + 1 < enclosingRows.size()) {
                    field = enclosingRows.get(level + 1).field();
                }
                columnBlock = body.declare("fieldBlock" + level, rowLevel.rows().invoke("getRawFieldBlock", Block.class, constantInt(field)));
            }
            BlockAccess access = declareBlockAccess(body, columnBlock, column);
            Variable position = body.declare(int.class, "position");

            CodeBlock.Builder loop = blockBuilder();
            // the position in each enclosing row block, then in the column's own block
            BytecodeExpression blockPosition = position;
            for (int level = 0; level < rowLevels.size(); level++) {
                RowLevel rowLevel = rowLevels.get(level);
                Variable rowPosition = loop.declare("rowPosition" + level, inlineIf(rowLevel.direct(), blockPosition, rowLevel.block().invoke("getUnderlyingValuePosition", int.class, blockPosition)));
                blockPosition = rowLevel.offsetBase().add(rowPosition);
            }
            Variable valuePosition = loop.declare("valuePosition", access.valuePosition(blockPosition));
            return new ColumnLoop(rowLevels, access, position, loop, valuePosition);
        }

        /**
         * Generates {@code void measureN(Block block, int positionCount, byte[][] slabs, int firstRow, int[] rowSizes)}
         * for a variable-width column (see {@link CompiledSort}).
         */
        private void generateMeasureColumn(Column column)
        {
            Parameter block = arg("block", Block.class);
            Parameter positionCount = arg("positionCount", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter firstRow = arg("firstRow", int.class);
            Parameter rowSizes = arg("rowSizes", int[].class);
            MethodDefinition method = definition.method(measureColumnName(column), void.class, block, positionCount, slabs, firstRow, rowSizes).access(PUBLIC, STATIC);
            CodeBlock.Builder body = method.body();
            if (column.kind() == ColumnKind.STRING && column.parent() < 0) {
                BlockAccess access = declareBlockAccess(body, block, column);
                body.append(boundMethodHandle(MEASURE_STRINGS).invoke(block, access.values(), access.direct(), positionCount, rowSizes));
                body.ret();
                return;
            }
            ColumnLoop columnLoop = declareColumnLoop(body, block, column);
            BlockAccess access = columnLoop.access();
            Optional<PackedAccess> packed = declarePackedAccess(body, access, column);
            Variable position = columnLoop.position();
            Variable valuePosition = columnLoop.valuePosition();

            CodeBlock.Builder measureValue = blockBuilder();
            switch (column.kind()) {
                case STRING -> measureValue.append(addRowSize(rowSizes, position, boundMethodHandle(STRING_BLOCK_VARIABLE_BYTES).invoke(access.values(), valuePosition)));
                case ARRAY, ARRAY_ROW, MAP -> {
                    RowAccess row = declareRow(measureValue, slabs, measureValue.declare("row", firstRow.add(position)));
                    measurePacked(measureValue, column, packed.orElseThrow(), valuePosition, row.slab(), row.offset().add(constantInt(column.fixedOffset())), rowSizes, position);
                }
                case GENERIC -> measureValue.append(addRowSize(
                        rowSizes,
                        position,
                        boundConstant(column.type(), Type.class).invoke("getFlatVariableWidthSize", int.class, access.values().cast(Block.class), valuePosition)));
                case LONG, DOUBLE, INT, ROW -> throw new IllegalArgumentException("not a variable-width column: " + column.kind());
            }
            CodeBlock.Builder loop = columnLoop.loop();
            loop.append(IfStatement.builder()
                    .condition(access.isNull(valuePosition).not())
                    .then(measureValue.build())
                    .build());
            body.append(countingLoop(position, constantInt(0), positionCount, loop.build()));
            body.ret();
        }

        private static BytecodeExpression addRowSize(Parameter rowSizes, BytecodeExpression position, BytecodeExpression size)
        {
            // a row's region is addressed with ints, so a row whose variable-width values need more than
            // Integer.MAX_VALUE bytes fails here
            return rowSizes.setElement(position, invokeStatic(Math.class, "addExact", int.class, rowSizes.getElement(position), size));
        }

        /**
         * Generates {@code long ingestN(Block block, int positionCount, byte[][] slabs, int firstRow, byte[][] rowChunks,
         * int[] rowCursors)}, which copies a column into its slots and its rows' regions and returns the bytes of its
         * variable-width values (see {@link CompiledSort}).
         */
        private void generateIngestColumn(Column column)
        {
            Parameter block = arg("block", Block.class);
            Parameter positionCount = arg("positionCount", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter firstRow = arg("firstRow", int.class);
            Parameter rowChunks = arg("rowChunks", byte[][].class);
            Parameter rowCursors = arg("rowCursors", int[].class);
            MethodDefinition method = definition.method(ingestColumnName(column), long.class, block, positionCount, slabs, firstRow, rowChunks, rowCursors).access(PUBLIC, STATIC);
            CodeBlock.Builder body = method.body();
            if (column.kind() == ColumnKind.STRING && column.parent() < 0) {
                BlockAccess access = declareBlockAccess(body, block, column);
                body.append(boundMethodHandle(INGEST_STRINGS).invoke(
                        block,
                        access.values(),
                        access.direct(),
                        positionCount,
                        slabs,
                        constantInt(rowLayout.shift()),
                        constantInt(rowLayout.mask()),
                        constantInt(rowLayout.rowSize()),
                        firstRow,
                        constantInt(column.fixedOffset()),
                        constantInt(column.nullByte()),
                        constantInt(column.nullMask()),
                        rowChunks,
                        rowCursors).ret());
                return;
            }
            ColumnLoop columnLoop = declareColumnLoop(body, block, column);
            BlockAccess access = columnLoop.access();
            Optional<PackedAccess> packed = declarePackedAccess(body, access, column);
            // the raw values and validity of a fixed-width column, so the loop reads arrays rather than calling the block
            Optional<RawValues> rawValues = declareRawValues(body, access, column);
            Variable variableBytes = body.declare("variableBytes", constantLong(0));
            Variable position = columnLoop.position();
            Variable valuePosition = columnLoop.valuePosition();

            CodeBlock.Builder loop = columnLoop.loop();
            RowAccess rowAccess = declareRow(loop, slabs, loop.declare("row", firstRow.add(position)));
            BytecodeExpression slab = rowAccess.slab();
            BytecodeExpression rowOffset = rowAccess.offset();
            BytecodeExpression slot = rowOffset.add(constantInt(column.fixedOffset()));

            CodeBlock.Builder writeValue = blockBuilder();
            switch (column.kind()) {
                case LONG, DOUBLE -> writeValue.append(boundMethodHandle(SET_LONG).invoke(slab, slot, rawValues.orElseThrow().value(valuePosition)));
                case INT -> writeValue.append(boundMethodHandle(SET_INT).invoke(slab, slot, rawValues.orElseThrow().value(valuePosition)));
                case STRING -> writeValue.append(variableBytes.set(variableBytes.add(
                        boundMethodHandle(WRITE_STRING).invoke(access.values(), valuePosition, slab, slot, rowChunks, rowCursors, position).cast(long.class))));
                // the fields are columns of their own
                case ROW -> {}
                case ARRAY, ARRAY_ROW, MAP -> writePacked(writeValue, column, packed.orElseThrow(), valuePosition, slab, slot, rowChunks, rowCursors, position, variableBytes);
                case GENERIC -> {
                    Type type = column.type();
                    MethodHandle writeFlat = typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION_NOT_NULL))
                            .asType(methodType(void.class, Block.class, int.class, byte[].class, int.class, byte[].class, int.class));
                    if (column.variableWidth()) {
                        Variable cursor = writeValue.declare("cursor", rowCursors.getElement(position));
                        writeValue.append(boundMethodHandle(writeFlat).invoke(access.values().cast(Block.class), valuePosition, slab, slot, rowChunks.getElement(position), cursor));
                        // read the length the value wrote to its slot, rather than measure the value again
                        Variable size = writeValue.declare("size", boundConstant(type, Type.class).invoke("getFlatVariableWidthLength", int.class, slab, slot));
                        writeValue.append(rowCursors.setElement(position, cursor.add(size)));
                        writeValue.append(variableBytes.set(variableBytes.add(size.cast(long.class))));
                    }
                    else {
                        writeValue.append(boundMethodHandle(writeFlat).invoke(access.values().cast(Block.class), valuePosition, slab, slot, constantNull(byte[].class), constantInt(0)));
                    }
                }
            }
            BytecodeExpression valueIsNull;
            if (rawValues.isPresent()) {
                valueIsNull = rawValues.get().isNull(valuePosition);
            }
            else {
                valueIsNull = access.isNull(valuePosition);
            }
            loop.append(IfStatement.builder()
                    .condition(valueIsNull)
                    .then(boundMethodHandle(SET_NULL).invoke(slab, rowOffset.add(constantInt(column.nullByte())), constantInt(column.nullMask())))
                    .otherwise(writeValue.build())
                    .build());

            ForLoop rows = countingLoop(position, constantInt(0), positionCount, loop.build());
            if (column.kind() == ColumnKind.ROW) {
                // a row column only records nulls; when it and its enclosing rows are row blocks themselves, the
                // position in its validity bitmap is a fixed offset from the page position, so only the null rows
                // are visited
                BytecodeExpression direct = access.direct();
                BytecodeExpression validOffset = access.values().invoke("getOffsetBase", int.class);
                for (RowLevel rowLevel : columnLoop.rowLevels()) {
                    direct = direct.and(rowLevel.direct());
                    validOffset = validOffset.add(rowLevel.offsetBase());
                }
                CodeBlock.Builder nullRows = blockBuilder();
                Variable valid = nullRows.declare("valid", access.values().invoke("getRawValueIsValid", long[].class));
                Variable validOffsetVariable = nullRows.declare("validOffset", validOffset);
                CodeBlock.Builder setNullRow = blockBuilder();
                RowAccess nullRow = declareRow(setNullRow, slabs, setNullRow.declare("row", firstRow.add(position)));
                setNullRow.append(boundMethodHandle(SET_NULL).invoke(
                        nullRow.slab(),
                        nullRow.offset().add(constantInt(column.nullByte())),
                        constantInt(column.nullMask())));
                nullRows.append(ForLoop.builder()
                        .initialize(position.set(boundMethodHandle(NEXT_UNSET).invoke(valid, validOffsetVariable, constantInt(0), positionCount)))
                        .condition(position.lessThan(positionCount))
                        .update(position.set(boundMethodHandle(NEXT_UNSET).invoke(valid, validOffsetVariable, position.add(constantInt(1)), positionCount)))
                        .body(setNullRow.build())
                        .build());
                body.append(IfStatement.builder()
                        .condition(access.mayHaveNull())
                        .then(IfStatement.builder()
                                .condition(direct)
                                .then(nullRows.build())
                                .otherwise(rows)
                                .build())
                        .build());
            }
            else {
                body.append(rows);
            }
            body.ret(variableBytes);
        }

        /**
         * One of the ROW columns enclosing a nested field, {@code level} rows below the channel: its block, the
         * {@link RowBlock} under that block, whether the block is the row block itself rather than a dictionary or run
         * over it, and the offset of the row block's positions in its field blocks.
         */
        private record RowLevel(BytecodeExpression block, Variable rows, Variable direct, Variable offsetBase) {}

        private static RowLevel declareRowLevel(CodeBlock.Builder body, BytecodeExpression block, int level)
        {
            Variable rows = body.declare("rows" + level, block.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(RowBlock.class));
            Variable direct = body.declare("rowsDirect" + level, block.instanceOf(ValueBlock.class));
            Variable offsetBase = body.declare("rowsOffsetBase" + level, rows.invoke("getOffsetBase", int.class));
            return new RowLevel(block, rows, direct, offsetBase);
        }

        /**
         * The raw values array of a {@link LongArrayBlock} or {@link IntArrayBlock}, the offset of its first value, and its
         * validity bitmap, null when no value is null.
         */
        private record RawValues(Variable values, Variable base, Variable valid)
        {
            BytecodeExpression value(BytecodeExpression position)
            {
                return values.getElement(base.add(position));
            }

            BytecodeExpression isNull(BytecodeExpression position)
            {
                return valid.isNotNull().and(invokeStatic(Bitmap.class, "isSet", boolean.class, valid, base, position).not());
            }
        }

        private static Optional<RawValues> declareRawValues(CodeBlock.Builder body, BlockAccess access, Column column)
        {
            return switch (column.kind()) {
                case LONG, DOUBLE -> Optional.of(declareRawValues(body, access, long[].class));
                case INT -> Optional.of(declareRawValues(body, access, int[].class));
                case STRING, ROW, ARRAY, ARRAY_ROW, MAP, GENERIC -> Optional.empty();
            };
        }

        private static RawValues declareRawValues(CodeBlock.Builder body, BlockAccess access, Class<?> arrayType)
        {
            return new RawValues(
                    body.declare("rawValues", access.values().invoke("getRawValues", arrayType)),
                    body.declare("rawBase", access.values().invoke("getRawValuesOffset", int.class)),
                    body.declare("rawValid", access.values().invoke("getRawValueIsValid", long[].class)));
        }

        /**
         * What the measure and ingest loops of a packed column read from its value block: the raw offsets of its arrays
         * or maps and their base; for an array of rows, the block of its rows, whether that is a row block itself, the
         * offset of the row block's positions in its field blocks and its validity bitmap (otherwise null, true, 0 and
         * empty); and the blocks of its sections.
         */
        private record PackedAccess(
                Variable offsets,
                Variable offsetBase,
                BytecodeExpression rows,
                BytecodeExpression rowsDirect,
                BytecodeExpression rowsBase,
                Optional<Variable> rowsValid,
                List<SectionAccess> sections) {}

        /**
         * The block of a section (array elements, a field of an array's rows, map keys or values), the value block
         * under it, whether it is that block itself, and the validity bitmap of the value block with its raw bit offset.
         */
        private record SectionAccess(Variable block, Variable values, Variable direct, Variable valid, Variable validBase) {}

        private static Optional<PackedAccess> declarePackedAccess(CodeBlock.Builder body, BlockAccess access, Column column)
        {
            if (!column.packed()) {
                return Optional.empty();
            }
            Variable offsets = body.declare("packedOffsets", access.values().invoke("getRawOffsets", int[].class));
            Variable offsetBase = body.declare("packedOffsetBase", access.values().invoke("getOffsetBase", int.class));
            BytecodeExpression rows = constantNull(Block.class);
            BytecodeExpression rowsDirect = constantTrue();
            BytecodeExpression rowsBase = constantInt(0);
            Optional<Variable> rowsValid = Optional.empty();
            List<BytecodeExpression> sectionBlocks = new ArrayList<>();
            switch (column.kind()) {
                case ARRAY -> sectionBlocks.add(access.values().invoke("getRawElementBlock", Block.class));
                case ARRAY_ROW -> {
                    Variable rowsBlock = body.declare("rowsBlock", access.values().invoke("getRawElementBlock", Block.class));
                    Variable rowValues = body.declare("rowValues", rowsBlock.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(RowBlock.class));
                    rows = rowsBlock;
                    rowsDirect = body.declare("rowsDirect", rowsBlock.instanceOf(ValueBlock.class));
                    rowsBase = body.declare("rowsBase", rowValues.invoke("getOffsetBase", int.class));
                    rowsValid = Optional.of(body.declare("rowsValid", rowValues.invoke("getRawValueIsValid", long[].class)));
                    for (int field = 0; field < column.sectionKinds().size(); field++) {
                        sectionBlocks.add(rowValues.invoke("getRawFieldBlock", Block.class, constantInt(field)));
                    }
                }
                case MAP -> {
                    sectionBlocks.add(access.values().invoke("getRawKeyBlock", Block.class));
                    sectionBlocks.add(access.values().invoke("getRawValueBlock", Block.class));
                }
                case LONG, DOUBLE, INT, STRING, ROW, GENERIC -> throw new IllegalArgumentException("not a packed column: " + column.kind());
            }
            ImmutableList.Builder<SectionAccess> sections = ImmutableList.builder();
            for (int section = 0; section < sectionBlocks.size(); section++) {
                ElementKind kind = column.sectionKinds().get(section);
                Variable block = body.declare("sectionBlock" + section, sectionBlocks.get(section));
                Variable values = body.declare("sectionValues" + section, block.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(kind.valueBlockType()));
                Variable direct = body.declare("sectionDirect" + section, block.instanceOf(ValueBlock.class));
                Variable valid = body.declare("sectionValid" + section, values.invoke("getRawValueIsValid", long[].class));
                String validBaseMethod = switch (kind) {
                    case BYTE, SHORT, INT, LONG -> "getRawValuesOffset";
                    case INT128 -> "getRawOffset";
                    case STRING -> "getRawArrayBase";
                };
                Variable validBase = body.declare("sectionValidBase" + section, values.invoke(validBaseMethod, int.class));
                sections.add(new SectionAccess(block, values, direct, valid, validBase));
            }
            return Optional.of(new PackedAccess(offsets, offsetBase, rows, rowsDirect, rowsBase, rowsValid, sections.build()));
        }

        /**
         * Writes the count, null flag and string byte counts of the packed value at {@code valuePosition} into its slot,
         * and adds the bytes the value takes in its row's region to {@code rowSizes}. An empty value writes nothing: its
         * slot keeps the zero count a new row starts with.
         */
        private static void measurePacked(
                CodeBlock.Builder body,
                Column column,
                PackedAccess packed,
                BytecodeExpression valuePosition,
                BytecodeExpression slab,
                BytecodeExpression slot,
                Parameter rowSizes,
                BytecodeExpression position)
        {
            Variable start = body.declare("start", packed.offsets().getElement(packed.offsetBase().add(valuePosition)));
            Variable length = body.declare("length", packed.offsets().getElement(packed.offsetBase().add(valuePosition).add(constantInt(1))).subtract(start));
            CodeBlock.Builder measure = blockBuilder();
            Variable hasNull = measure.declare("hasNull", constantFalse());
            if (packed.rowsValid().isPresent()) {
                measure.append(hasNull.set(boundMethodHandle(HAS_NULL_ELEMENTS).invoke(
                        packed.rowsValid().get(),
                        packed.rowsBase(),
                        packed.rows(),
                        packed.rowsDirect(),
                        constantNull(Block.class),
                        constantTrue(),
                        constantInt(0),
                        start,
                        length)));
            }
            int width = 0;
            for (int section = 0; section < column.sectionKinds().size(); section++) {
                width += column.sectionKinds().get(section).width();
                if (column.nullBitmap(section) < 0) {
                    continue;
                }
                SectionAccess access = packed.sections().get(section);
                measure.append(IfStatement.builder()
                        .condition(hasNull.not())
                        .then(hasNull.set(boundMethodHandle(HAS_NULL_ELEMENTS).invoke(
                                access.valid(),
                                access.validBase(),
                                access.block(),
                                access.direct(),
                                packed.rows(),
                                packed.rowsDirect(),
                                packed.rowsBase(),
                                start,
                                length)))
                        .build());
            }
            Variable size = measure.declare("size", invokeStatic(Math.class, "multiplyExact", int.class, length, constantInt(width)));
            for (int section = 0; section < column.sectionKinds().size(); section++) {
                if (column.sectionKinds().get(section) != ElementKind.STRING) {
                    continue;
                }
                SectionAccess access = packed.sections().get(section);
                Variable stringBytes = measure.declare("stringBytes" + section, boundMethodHandle(STRING_BYTES).invoke(
                        access.values(),
                        access.block(),
                        access.direct(),
                        packed.rows(),
                        packed.rowsDirect(),
                        packed.rowsBase(),
                        start,
                        length));
                measure.append(boundMethodHandle(SET_INT).invoke(slab, slot.add(constantInt(column.stringBytesOffset(section))), stringBytes));
                measure.append(size.set(invokeStatic(Math.class, "addExact", int.class, size, stringBytes)));
            }
            Variable bitmapBytes = measure.declare("bitmapBytes", boundMethodHandle(NULL_BITMAP_BYTES).invoke(length));
            measure.append(size.set(invokeStatic(Math.class, "addExact", int.class, size, inlineIf(hasNull, bitmapBytes.multiply(constantInt(column.nullBitmaps())), constantInt(0)))));
            measure.append(boundMethodHandle(SET_PACKED_HEADER).invoke(slab, slot, length, hasNull));
            measure.append(addRowSize(rowSizes, position, size));
            body.append(IfStatement.builder()
                    .condition(length.greaterThan(constantInt(0)))
                    .then(measure.build())
                    .build());
        }

        /**
         * Writes the packed value at {@code valuePosition}, whose slot {@link #measurePacked} wrote, at the cursor of the
         * row at {@code position} of the page, moves the cursor past it, and adds the bytes it took to
         * {@code variableBytes}.
         */
        private static void writePacked(
                CodeBlock.Builder body,
                Column column,
                PackedAccess packed,
                BytecodeExpression valuePosition,
                BytecodeExpression slab,
                BytecodeExpression slot,
                Parameter rowChunks,
                Parameter rowCursors,
                BytecodeExpression position,
                Variable variableBytes)
        {
            Variable start = body.declare("start", packed.offsets().getElement(packed.offsetBase().add(valuePosition)));
            Variable length = body.declare("length", packed.offsets().getElement(packed.offsetBase().add(valuePosition).add(constantInt(1))).subtract(start));
            CodeBlock.Builder write = blockBuilder();
            Variable hasNull = write.declare("hasNull", boundMethodHandle(PACKED_HAS_NULL).invoke(slab, slot));
            Variable bitmapBytes = write.declare("bitmapBytes", boundMethodHandle(NULL_BITMAP_BYTES).invoke(length));
            Variable nullBytes = write.declare("nullBytes", inlineIf(hasNull, bitmapBytes.multiply(constantInt(column.nullBitmaps())), constantInt(0)));
            Variable chunk = write.declare("chunk", rowChunks.getElement(position));
            Variable offset = write.declare("offset", rowCursors.getElement(position));
            if (packed.rowsValid().isPresent()) {
                write.append(IfStatement.builder()
                        .condition(hasNull)
                        .then(boundMethodHandle(WRITE_NULLS).invoke(
                                packed.rowsValid().get(),
                                packed.rowsBase(),
                                packed.rows(),
                                packed.rowsDirect(),
                                start,
                                length,
                                chunk,
                                offset))
                        .build());
            }
            Variable dataOffset = write.declare("dataOffset", offset.add(nullBytes));
            for (int section = 0; section < column.sectionKinds().size(); section++) {
                SectionAccess access = packed.sections().get(section);
                int nullBitmap = column.nullBitmap(section);
                BytecodeExpression nullOffset = constantInt(-1);
                if (nullBitmap >= 0) {
                    nullOffset = inlineIf(hasNull, offset.add(bitmapBytes.multiply(constantInt(nullBitmap))), constantInt(-1));
                }
                MethodHandle writeSection = switch (column.sectionKinds().get(section)) {
                    case BYTE -> WRITE_BYTES;
                    case SHORT -> WRITE_SHORTS;
                    case INT -> WRITE_INTS;
                    case LONG -> WRITE_LONGS;
                    case INT128 -> WRITE_INT128S;
                    case STRING -> WRITE_STRINGS;
                };
                write.append(dataOffset.set(boundMethodHandle(writeSection).invoke(
                        access.values(),
                        access.block(),
                        access.direct(),
                        packed.rows(),
                        packed.rowsDirect(),
                        packed.rowsBase(),
                        start,
                        length,
                        chunk,
                        dataOffset,
                        nullOffset)));
            }
            write.append(rowCursors.setElement(position, dataOffset));
            write.append(variableBytes.set(variableBytes.add(dataOffset.subtract(offset).cast(long.class))));
            body.append(IfStatement.builder()
                    .condition(length.greaterThan(constantInt(0)))
                    .then(write.build())
                    .build());
        }

        // first key segment

        private void generateEncodeFirstSegment()
        {
            Parameter page = arg("page", Page.class);
            Parameter positionCount = arg("positionCount", int.class);
            Parameter entryChunks = arg("entryChunks", long[][].class);
            Parameter firstEntry = arg("firstEntry", int.class);
            MethodDefinition method = definition.method("encodeFirstSegment", void.class, page, positionCount, entryChunks, firstEntry).access(PUBLIC);
            CodeBlock.Builder body = method.body();
            Optional<KeySegment> firstSegment = keyLayout.firstSegment();
            if (firstSegment.isPresent()) {
                KeySegment segment = firstSegment.get();
                switch (segment.kind()) {
                    case PREFIX -> {
                        for (KeyField field : segment.fields()) {
                            MethodDefinition encodeField = generateEncodeFirstField(field);
                            body.append(invokeStatic(encodeField, page.invoke("getBlock", Block.class, constantInt(field.channel())), positionCount, entryChunks, firstEntry));
                        }
                    }
                    case STRING -> {
                        MethodDefinition encodeString = generateEncodeFirstString(segment);
                        body.append(invokeStatic(encodeString, page.invoke("getBlock", Block.class, constantInt(segment.stringChannel())), positionCount, entryChunks, firstEntry));
                    }
                    // a comparator segment has no key bits
                    case COMPARATOR -> {}
                }
            }
            body.ret();
        }

        private MethodDefinition generateEncodeFirstString(KeySegment segment)
        {
            Column column = rowLayout.columns().get(segment.stringChannel());
            Parameter block = arg("block", Block.class);
            Parameter positionCount = arg("positionCount", int.class);
            Parameter entryChunks = arg("entryChunks", long[][].class);
            Parameter firstEntry = arg("firstEntry", int.class);
            MethodDefinition method = definition.method("encodeKey" + segment.startKey(), void.class, block, positionCount, entryChunks, firstEntry).access(PRIVATE, STATIC);
            CodeBlock.Builder body = method.body();
            BlockAccess access = declareBlockAccess(body, block, column);
            Variable position = body.declare(int.class, "position");

            CodeBlock.Builder loop = blockBuilder();
            Variable valuePosition = loop.declare("valuePosition", access.valuePosition(position));
            EntryAccess entry = declareEntry(loop, entryChunks, firstEntry.add(position));
            loop.append(IfStatement.builder()
                    .condition(access.isNull(valuePosition))
                    .then(boundMethodHandle(ENCODE_NULL_STRING).invoke(constantBoolean(segment.stringNullsFirst()), entry.chunk(), entry.index()))
                    .otherwise(boundMethodHandle(ENCODE_STRING).invoke(
                            access.values(),
                            valuePosition,
                            constantInt(segment.stringByteOffset()),
                            constantBoolean(segment.stringDescending()),
                            constantBoolean(segment.stringNullsFirst()),
                            entry.chunk(),
                            entry.index()))
                    .build());
            body.append(countingLoop(position, constantInt(0), positionCount, loop.build()));
            body.ret();
            return method;
        }

        private MethodDefinition generateEncodeFirstField(KeyField field)
        {
            Column column = rowLayout.columns().get(field.channel());
            Parameter block = arg("block", Block.class);
            Parameter positionCount = arg("positionCount", int.class);
            Parameter entryChunks = arg("entryChunks", long[][].class);
            Parameter firstEntry = arg("firstEntry", int.class);
            MethodDefinition method = definition.method("encodeKey" + field.key(), void.class, block, positionCount, entryChunks, firstEntry).access(PRIVATE, STATIC);
            CodeBlock.Builder body = method.body();
            BlockAccess access = declareBlockAccess(body, block, column);
            Variable position = body.declare(int.class, "position");

            CodeBlock.Builder loop = blockBuilder();
            Variable valuePosition = loop.declare("valuePosition", access.valuePosition(position));
            EntryAccess entry = declareEntry(loop, entryChunks, firstEntry.add(position));
            BytecodeExpression prefix = switch (column.kind()) {
                case LONG, INT, DOUBLE -> boundMethodHandle(nativePrefixOperator(column, field)).invoke(blockValue(column, access.values(), valuePosition));
                case GENERIC -> {
                    MethodHandle prefixOperator = typeOperators.getSortKeyPrefixOperator(column.type(), prefixOrder(field), simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL))
                            .asType(methodType(long.class, Block.class, int.class));
                    yield boundMethodHandle(prefixOperator).invoke(access.values().cast(Block.class), valuePosition);
                }
                case STRING -> throw new IllegalArgumentException("column " + column.index() + " is a string key, which is encoded as string segments");
                case ROW, ARRAY, ARRAY_ROW, MAP -> throw new IllegalArgumentException("not a sort key column: " + column.kind());
            };
            loop.append(IfStatement.builder()
                    .condition(access.isNull(valuePosition))
                    .then(encodeNullField(field, entry))
                    .otherwise(encodeField(field, entry, prefix))
                    .build());
            body.append(countingLoop(position, constantInt(0), positionCount, loop.build()));
            body.ret();
            return method;
        }

        // later prefix segments

        private void generateEncodePrefixSegment()
        {
            Parameter startKey = arg("startKey", int.class);
            Parameter entryChunks = arg("entryChunks", long[][].class);
            Parameter from = arg("from", int.class);
            Parameter to = arg("to", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter variableData = arg("variableData", AppendOnlyVariableWidthData.class);
            MethodDefinition method = definition.method("encodePrefixSegment", void.class, startKey, entryChunks, from, to, slabs, variableData).access(PUBLIC);
            CodeBlock.Builder body = method.body();
            for (KeySegment segment : keyLayout.startSegments()) {
                if (segment.kind() == KeyKind.PREFIX) {
                    MethodDefinition encodeSegment = generateEncodeSegment(segment);
                    body.append(IfStatement.builder()
                            .condition(startKey.equal(constantInt(segment.startKey())))
                            .then(blockBuilder()
                                    .append(invokeStatic(encodeSegment, entryChunks, from, to, slabs, variableData))
                                    .ret()
                                    .build())
                            .build());
                }
            }
            body.throwObject(boundMethodHandle(NO_PREFIX_SEGMENT).invoke(startKey));
        }

        private MethodDefinition generateEncodeSegment(KeySegment segment)
        {
            Parameter entryChunks = arg("entryChunks", long[][].class);
            Parameter from = arg("from", int.class);
            Parameter to = arg("to", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter variableData = arg("variableData", AppendOnlyVariableWidthData.class);
            MethodDefinition method = definition.method("encodeSegment" + segment.startKey(), void.class, entryChunks, from, to, slabs, variableData).access(PRIVATE, STATIC);
            CodeBlock.Builder body = method.body();
            Variable entryIndex = body.declare(int.class, "entry");

            CodeBlock.Builder loop = blockBuilder();
            EntryAccess entry = declareEntry(loop, entryChunks, entryIndex);
            Variable row = loop.declare("row", boundMethodHandle(RESET_KEY).invoke(entry.chunk(), entry.index()));
            RowAccess rowAccess = declareRow(loop, slabs, row);
            for (KeyField field : segment.fields()) {
                Column column = rowLayout.columns().get(field.channel());
                loop.append(IfStatement.builder()
                        .condition(isNull(rowAccess, column))
                        .then(encodeNullField(field, entry))
                        .otherwise(encodeField(field, entry, rowPrefix(field, column, rowAccess, variableData)))
                        .build());
            }
            body.append(countingLoop(entryIndex, from, to, loop.build()));
            body.ret();
            return method;
        }

        private BytecodeExpression rowPrefix(KeyField field, Column column, RowAccess row, BytecodeExpression variableData)
        {
            BytecodeExpression slot = row.offset().add(constantInt(column.fixedOffset()));
            return switch (column.kind()) {
                case LONG, INT, DOUBLE -> boundMethodHandle(nativePrefixOperator(column, field)).invoke(slotValue(column, row.slab(), slot));
                case GENERIC -> {
                    MethodHandle prefixOperator = typeOperators.getSortKeyPrefixOperator(column.type(), prefixOrder(field), simpleConvention(FAIL_ON_NULL, FLAT))
                            .asType(methodType(long.class, byte[].class, int.class, byte[].class, int.class));
                    yield boundMethodHandle(prefixOperator).invoke(row.slab(), slot, variableChunk(column, row, variableData), variableOffset(column, row));
                }
                case STRING -> throw new IllegalArgumentException("column " + column.index() + " is a string key, which is encoded as string segments");
                case ROW, ARRAY, ARRAY_ROW, MAP -> throw new IllegalArgumentException("not a sort key column: " + column.kind());
            };
        }

        // comparison

        private void generateCompareRows()
        {
            List<MethodDefinition> keyMethods = new ArrayList<>();
            for (int key = 0; key < keyLayout.keys().size(); key++) {
                keyMethods.add(generateCompareKey(key));
            }

            Parameter firstKey = arg("firstKey", int.class);
            Parameter leftSlab = arg("leftSlab", byte[].class);
            Parameter leftOffset = arg("leftOffset", int.class);
            Parameter rightSlab = arg("rightSlab", byte[].class);
            Parameter rightOffset = arg("rightOffset", int.class);
            Parameter variableData = arg("variableData", AppendOnlyVariableWidthData.class);
            MethodDefinition method = definition.method("compareRows", int.class, firstKey, leftSlab, leftOffset, rightSlab, rightOffset, variableData).access(PUBLIC);
            CodeBlock.Builder body = method.body();
            for (int key = 0; key < keyMethods.size(); key++) {
                CodeBlock.Builder compareKey = blockBuilder();
                Variable comparison = compareKey.declare("comparison", invokeStatic(keyMethods.get(key), leftSlab, leftOffset, rightSlab, rightOffset, variableData));
                compareKey.append(IfStatement.builder()
                        .condition(comparison.notEqual(constantInt(0)))
                        .then(comparison.ret())
                        .build());
                body.append(IfStatement.builder()
                        .condition(firstKey.lessThanOrEqual(constantInt(key)))
                        .then(compareKey.build())
                        .build());
            }
            body.ret(constantInt(0));
        }

        private MethodDefinition generateCompareKey(int key)
        {
            SortKey sortKey = keyLayout.keys().get(key);
            Column column = rowLayout.columns().get(sortKey.channel());
            Parameter leftSlab = arg("leftSlab", byte[].class);
            Parameter leftOffset = arg("leftOffset", int.class);
            Parameter rightSlab = arg("rightSlab", byte[].class);
            Parameter rightOffset = arg("rightOffset", int.class);
            Parameter variableData = arg("variableData", AppendOnlyVariableWidthData.class);
            MethodDefinition method = definition.method("compareKey" + key, int.class, leftSlab, leftOffset, rightSlab, rightOffset, variableData).access(PRIVATE, STATIC);
            CodeBlock.Builder body = method.body();
            RowAccess left = new RowAccess(leftSlab, leftOffset);
            RowAccess right = new RowAccess(rightSlab, rightOffset);
            Variable leftNull = body.declare("leftNull", isNull(left, column));
            Variable rightNull = body.declare("rightNull", isNull(right, column));
            body.append(IfStatement.builder()
                    .condition(leftNull.or(rightNull))
                    .then(boundMethodHandle(COMPARE_NULLS).invoke(leftNull, rightNull, constantBoolean(sortKey.sortOrder().isNullsFirst())).ret())
                    .build());

            BytecodeExpression leftSlot = leftOffset.add(constantInt(column.fixedOffset()));
            BytecodeExpression rightSlot = rightOffset.add(constantInt(column.fixedOffset()));
            BytecodeExpression comparison = switch (column.kind()) {
                case LONG, INT, DOUBLE -> {
                    Class<?> javaType = column.type().getJavaType();
                    MethodHandle compare = comparisonOperator(column.type(), sortKey.sortOrder(), simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL))
                            .asType(methodType(long.class, javaType, javaType));
                    yield boundMethodHandle(compare).invoke(slotValue(column, leftSlab, leftSlot), slotValue(column, rightSlab, rightSlot));
                }
                case STRING -> boundMethodHandle(COMPARE_STRINGS).invoke(
                        leftSlab,
                        leftSlot,
                        variableChunk(column, left, variableData),
                        variableOffset(column, left),
                        rightSlab,
                        rightSlot,
                        variableChunk(column, right, variableData),
                        variableOffset(column, right));
                case ROW, ARRAY, ARRAY_ROW, MAP -> throw new IllegalArgumentException("not a sort key column: " + column.kind());
                case GENERIC -> {
                    MethodHandle compare = comparisonOperator(column.type(), sortKey.sortOrder(), simpleConvention(FAIL_ON_NULL, FLAT, FLAT))
                            .asType(methodType(long.class, byte[].class, int.class, byte[].class, int.class, byte[].class, int.class, byte[].class, int.class));
                    yield boundMethodHandle(compare).invoke(
                            leftSlab,
                            leftSlot,
                            variableChunk(column, left, variableData),
                            variableOffset(column, left),
                            rightSlab,
                            rightSlot,
                            variableChunk(column, right, variableData),
                            variableOffset(column, right));
                }
            };
            if (!sortKey.sortOrder().isAscending()) {
                comparison = comparison.negate();
            }
            body.ret(comparison.cast(int.class));
            return method;
        }

        private MethodHandle comparisonOperator(Type type, SortOrder sortOrder, InvocationConvention convention)
        {
            // as in the ordering operator, unordered values (NaN) compare first for NULLS FIRST and last for NULLS LAST,
            // and the caller negates the comparison for DESC
            if (sortOrder.isNullsFirst()) {
                return typeOperators.getComparisonUnorderedFirstOperator(type, convention);
            }
            return typeOperators.getComparisonUnorderedLastOperator(type, convention);
        }

        // output

        private void generateGatherTile()
        {
            List<MethodDefinition> columnMethods = new ArrayList<>();
            // each variable-width column moves the tile's cursors past its bytes to the next column's, so every column
            // is gathered, in the order of the columns' bytes in the rows' regions
            for (Column column : rowLayout.copyOrder()) {
                // a row column has no gather loop: its nulls are gathered with its first field, which is null wherever
                // the row is
                if (column.kind() != ColumnKind.ROW) {
                    columnMethods.add(generateGatherColumn(column));
                }
            }

            Parameter outputs = arg("outputs", Object[].class);
            Parameter outputPosition = arg("outputPosition", int.class);
            Parameter tileSlabs = arg("tileSlabs", int[].class);
            Parameter tileOffsets = arg("tileOffsets", int[].class);
            Parameter count = arg("count", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter tileChunks = arg("tileChunks", byte[][].class);
            Parameter tileCursors = arg("tileCursors", int[].class);
            MethodDefinition method = definition.method("gatherTile", void.class, outputs, outputPosition, tileSlabs, tileOffsets, count, slabs, tileChunks, tileCursors).access(PUBLIC);
            CodeBlock.Builder body = method.body();
            for (MethodDefinition columnMethod : columnMethods) {
                body.append(invokeStatic(columnMethod, outputs, outputPosition, tileSlabs, tileOffsets, count, slabs, tileChunks, tileCursors));
            }
            body.ret();
        }

        /**
         * Generates {@code void gatherN(Object[] outputs, int outputPosition, int[] tileSlabs, int[] tileOffsets, int count,
         * byte[][] slabs, byte[][] tileChunks, int[] tileCursors)}, which appends a tile of rows to a column's output, and
         * for a variable-width column moves the cursor of each row past the bytes it read. A column that is the first
         * field of a row column, or of the first field's row and so on, also gathers the nulls of those rows: a null row
         * has null fields, so it only has to be checked where the field is null.
         */
        private MethodDefinition generateGatherColumn(Column column)
        {
            Parameter outputs = arg("outputs", Object[].class);
            Parameter outputPosition = arg("outputPosition", int.class);
            Parameter tileSlabs = arg("tileSlabs", int[].class);
            Parameter tileOffsets = arg("tileOffsets", int[].class);
            Parameter count = arg("count", int.class);
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter tileChunks = arg("tileChunks", byte[][].class);
            Parameter tileCursors = arg("tileCursors", int[].class);
            MethodDefinition method = definition.method(
                            "gather" + column.index(),
                            void.class,
                            outputs,
                            outputPosition,
                            tileSlabs,
                            tileOffsets,
                            count,
                            slabs,
                            tileChunks,
                            tileCursors)
                    .access(PRIVATE, STATIC);
            CodeBlock.Builder body = method.body();
            int slot = column.outputSlot();
            Variable i = body.declare(int.class, "i");

            CodeBlock.Builder loop = blockBuilder();
            RowAccess row = new RowAccess(loop.declare("slab", slabs.getElement(tileSlabs.getElement(i))), loop.declare("rowOffset", tileOffsets.getElement(i)));
            GatherLoop gather = new GatherLoop(outputs, outputPosition, tileSlabs, tileOffsets, count, slabs, tileChunks, tileCursors, i, row);
            BytecodeExpression valueSlot = row.offset().add(constantInt(column.fixedOffset()));
            BytecodeExpression position = outputPosition.add(i);
            NullRows nullRows = declareNullRows(body, column, outputs);
            switch (column.kind()) {
                case LONG, DOUBLE, INT -> {
                    Class<?> arrayType = long[].class;
                    BytecodeExpression value = boundMethodHandle(GET_LONG).invoke(row.slab(), valueSlot);
                    if (column.kind() == ColumnKind.INT) {
                        arrayType = int[].class;
                        value = boundMethodHandle(GET_INT).invoke(row.slab(), valueSlot);
                    }
                    Variable values = body.declare("values", outputs.getElement(slot + OUTPUT_VALUES).cast(arrayType));
                    Variable valid = body.declare("valid", outputs.getElement(slot + OUTPUT_VALID).cast(long[].class));
                    loop.append(IfStatement.builder()
                            .condition(isNull(row, column))
                            .then(nullRows.clear(invokeStatic(Bitmap.class, "clear", void.class, valid, constantInt(0), position), row, position))
                            .otherwise(values.setElement(position, value))
                            .build());
                    body.append(countingLoop(i, constantInt(0), count, loop.build()));
                }
                case STRING -> generateGatherStrings(body, loop, column, nullRows, gather);
                case ROW -> throw new IllegalArgumentException("row nulls are gathered with the first field");
                case ARRAY, ARRAY_ROW, MAP -> generateGatherPacked(body, loop, column, nullRows, gather);
                case GENERIC -> {
                    Variable builder = body.declare("builder", outputs.getElement(slot + OUTPUT_VALUES).cast(BlockBuilder.class));
                    MethodHandle readFlat = typeOperators.getReadValueOperator(column.type(), simpleConvention(BLOCK_BUILDER, FLAT))
                            .asType(methodType(void.class, byte[].class, int.class, byte[].class, int.class, BlockBuilder.class));
                    CodeBlock.Builder readValue = blockBuilder();
                    if (column.variableWidth()) {
                        Variable cursor = readValue.declare("cursor", tileCursors.getElement(i));
                        readValue.append(boundMethodHandle(readFlat).invoke(row.slab(), valueSlot, tileChunks.getElement(i), cursor, builder));
                        readValue.append(tileCursors.setElement(i, cursor.add(boundConstant(column.type(), Type.class).invoke("getFlatVariableWidthLength", int.class, row.slab(), valueSlot))));
                    }
                    else {
                        readValue.append(boundMethodHandle(readFlat).invoke(row.slab(), valueSlot, constantNull(byte[].class), constantInt(0), builder));
                    }
                    loop.append(IfStatement.builder()
                            .condition(isNull(row, column))
                            .then(nullRows.clear(builder.invoke("appendNull", BlockBuilder.class).pop(), row, position))
                            .otherwise(readValue.build())
                            .build());
                    body.append(countingLoop(i, constantInt(0), count, loop.build()));
                }
            }
            body.ret();
            return method;
        }

        /**
         * The parameters of a column's gather method (see {@link #generateGatherColumn}), and its loop variable
         * {@code i} over the tile with the {@code row} it reads.
         */
        private record GatherLoop(
                Parameter outputs,
                Parameter outputPosition,
                Parameter tileSlabs,
                Parameter tileOffsets,
                Parameter count,
                Parameter slabs,
                Parameter tileChunks,
                Parameter tileCursors,
                Variable i,
                RowAccess row) {}

        /**
         * Gathers a string column in two passes over the tile, so a page of strings is built without a block builder:
         * the first writes each value's end offset and the nulls, and the second copies the bytes, after the output
         * bytes are grown once for the whole tile. A column with references to shared strings takes the same passes in
         * {@link FlatSortSharedStrings#gatherStrings}.
         */
        private static void generateGatherStrings(
                CodeBlock.Builder body,
                CodeBlock.Builder lengthLoop,
                Column column,
                NullRows nullRows,
                GatherLoop gather)
        {
            int slot = column.outputSlot();
            if (column.shareable()) {
                body.append(IfStatement.builder()
                        .condition(gather.outputs().getElement(slot + OUTPUT_SHARED_STRINGS).isNotNull())
                        .then(blockBuilder()
                                .append(boundMethodHandle(GATHER_SHARED_STRINGS).invoke(
                                        gather.outputs(),
                                        constantInt(slot),
                                        gather.outputPosition(),
                                        gather.tileSlabs(),
                                        gather.tileOffsets(),
                                        gather.count(),
                                        gather.slabs(),
                                        gather.tileChunks(),
                                        gather.tileCursors(),
                                        constantInt(column.fixedOffset()),
                                        constantInt(column.nullByte()),
                                        constantInt(column.nullMask())))
                                .ret()
                                .build())
                        .build());
            }
            Variable offsets = body.declare("offsets", gather.outputs().getElement(slot + OUTPUT_VALUES).cast(int[].class));
            Variable valid = body.declare("valid", gather.outputs().getElement(slot + OUTPUT_VALID).cast(long[].class));
            Variable size = body.declare("size", offsets.getElement(gather.outputPosition()));
            BytecodeExpression position = gather.outputPosition().add(gather.i());
            BytecodeExpression valueSlot = gather.row().offset().add(constantInt(column.fixedOffset()));

            lengthLoop.append(IfStatement.builder()
                    .condition(isNull(gather.row(), column))
                    .then(nullRows.clear(invokeStatic(Bitmap.class, "clear", void.class, valid, constantInt(0), position), gather.row(), position))
                    .otherwise(size.set(size.add(boundMethodHandle(STRING_LENGTH).invoke(gather.row().slab(), valueSlot))))
                    .build());
            lengthLoop.append(offsets.setElement(position.add(constantInt(1)), size));
            body.append(countingLoop(gather.i(), constantInt(0), gather.count(), lengthLoop.build()));

            Variable bytes = body.declare("bytes", gather.outputs().getElement(slot + OUTPUT_BYTES).cast(byte[].class));
            body.append(IfStatement.builder()
                    .condition(size.greaterThan(bytes.length()))
                    .then(blockBuilder()
                            .append(bytes.set(boundMethodHandle(ENSURE_BYTE_CAPACITY).invoke(bytes, size)))
                            .append(gather.outputs().setElement(slot + OUTPUT_BYTES, bytes))
                            .build())
                    .build());

            CodeBlock.Builder copyLoop = blockBuilder();
            Variable start = copyLoop.declare("start", offsets.getElement(position));
            Variable length = copyLoop.declare("length", offsets.getElement(position.add(constantInt(1))).subtract(start));
            copyLoop.append(IfStatement.builder()
                    .condition(length.greaterThan(constantInt(0)))
                    .then(gather.tileCursors().setElement(gather.i(), boundMethodHandle(COPY_STRING).invoke(
                            gather.slabs().getElement(gather.tileSlabs().getElement(gather.i())),
                            gather.tileOffsets().getElement(gather.i()).add(constantInt(column.fixedOffset())),
                            length,
                            gather.tileChunks().getElement(gather.i()),
                            gather.tileCursors().getElement(gather.i()),
                            bytes,
                            start)))
                    .build());
            body.append(countingLoop(gather.i(), constantInt(0), gather.count(), copyLoop.build()));
        }

        /**
         * Gathers a packed column in two passes over the tile, so a page of packed values is built without a block
         * builder: the first writes each value's end offset in the elements (and sums the string bytes of each string
         * section) and the nulls, and the second copies each value's sections, after the outputs of each section are
         * grown once for the whole tile.
         */
        private static void generateGatherPacked(
                CodeBlock.Builder body,
                CodeBlock.Builder lengthLoop,
                Column column,
                NullRows nullRows,
                GatherLoop gather)
        {
            int slot = column.outputSlot();
            List<ElementKind> kinds = column.sectionKinds();
            Variable offsets = body.declare("offsets", gather.outputs().getElement(slot + OUTPUT_VALUES).cast(int[].class));
            Variable valid = body.declare("valid", gather.outputs().getElement(slot + OUTPUT_VALID).cast(long[].class));
            Variable elementCount = body.declare("elementCount", offsets.getElement(gather.outputPosition()));
            // the string bytes of each string section
            List<Optional<Variable>> byteCounts = new ArrayList<>();
            for (int section = 0; section < kinds.size(); section++) {
                Optional<Variable> byteCount = Optional.empty();
                if (kinds.get(section) == ElementKind.STRING) {
                    byteCount = Optional.of(body.declare(
                            "byteCount" + section,
                            gather.outputs().getElement(column.sectionSlot(section) + OUTPUT_VALUES).cast(int[].class).getElement(elementCount)));
                }
                byteCounts.add(byteCount);
            }
            BytecodeExpression position = gather.outputPosition().add(gather.i());
            BytecodeExpression valueSlot = gather.row().offset().add(constantInt(column.fixedOffset()));

            CodeBlock.Builder countValue = blockBuilder()
                    .append(elementCount.set(elementCount.add(boundMethodHandle(PACKED_LENGTH).invoke(gather.row().slab(), valueSlot))));
            for (int section = 0; section < kinds.size(); section++) {
                if (byteCounts.get(section).isPresent()) {
                    Variable byteCount = byteCounts.get(section).get();
                    countValue.append(byteCount.set(byteCount.add(boundMethodHandle(GET_INT).invoke(
                            gather.row().slab(),
                            valueSlot.add(constantInt(column.stringBytesOffset(section)))))));
                }
            }
            lengthLoop.append(IfStatement.builder()
                    .condition(isNull(gather.row(), column))
                    .then(nullRows.clear(invokeStatic(Bitmap.class, "clear", void.class, valid, constantInt(0), position), gather.row(), position))
                    .otherwise(countValue.build())
                    .build());
            lengthLoop.append(offsets.setElement(position.add(constantInt(1)), elementCount));
            body.append(countingLoop(gather.i(), constantInt(0), gather.count(), lengthLoop.build()));

            // grow every output of the sections, and the validity bitmap of an array's rows, for the tile's elements
            Optional<Variable> rowsValid = Optional.empty();
            if (column.kind() == ColumnKind.ARRAY_ROW) {
                Variable grownRowsValid = body.declare("rowsValid", boundMethodHandle(ENSURE_VALID_CAPACITY).invoke(
                        gather.outputs().getElement(slot + OUTPUT_ARRAY_ROW_VALID).cast(long[].class),
                        elementCount));
                body.append(gather.outputs().setElement(slot + OUTPUT_ARRAY_ROW_VALID, grownRowsValid));
                rowsValid = Optional.of(grownRowsValid);
            }
            List<Variable> values = new ArrayList<>();
            List<Optional<Variable>> bytes = new ArrayList<>();
            List<Optional<Variable>> sectionValid = new ArrayList<>();
            for (int section = 0; section < kinds.size(); section++) {
                int sectionSlot = column.sectionSlot(section);
                BytecodeExpression current = gather.outputs().getElement(sectionSlot + OUTPUT_VALUES);
                BytecodeExpression grown = switch (kinds.get(section)) {
                    case BYTE -> boundMethodHandle(ENSURE_BYTE_CAPACITY).invoke(current.cast(byte[].class), elementCount);
                    case SHORT -> boundMethodHandle(ENSURE_SHORT_CAPACITY).invoke(current.cast(short[].class), elementCount);
                    case INT -> boundMethodHandle(ENSURE_INT_CAPACITY).invoke(current.cast(int[].class), elementCount);
                    case LONG -> boundMethodHandle(ENSURE_LONG_CAPACITY).invoke(current.cast(long[].class), elementCount);
                    case INT128 -> boundMethodHandle(ENSURE_LONG_CAPACITY).invoke(current.cast(long[].class), elementCount.multiply(constantInt(2)));
                    case STRING -> boundMethodHandle(ENSURE_INT_CAPACITY).invoke(current.cast(int[].class), elementCount.add(constantInt(1)));
                };
                Variable sectionValues = body.declare("values" + section, grown);
                body.append(gather.outputs().setElement(sectionSlot + OUTPUT_VALUES, sectionValues));
                values.add(sectionValues);
                Optional<Variable> sectionBytes = Optional.empty();
                if (kinds.get(section) == ElementKind.STRING) {
                    Variable grownBytes = body.declare("bytes" + section, boundMethodHandle(ENSURE_BYTE_CAPACITY).invoke(
                            gather.outputs().getElement(sectionSlot + OUTPUT_BYTES).cast(byte[].class),
                            byteCounts.get(section).orElseThrow()));
                    body.append(gather.outputs().setElement(sectionSlot + OUTPUT_BYTES, grownBytes));
                    sectionBytes = Optional.of(grownBytes);
                }
                bytes.add(sectionBytes);
                Optional<Variable> validVariable = Optional.empty();
                if (column.nullBitmap(section) >= 0) {
                    Variable grownValid = body.declare("valid" + section, boundMethodHandle(ENSURE_VALID_CAPACITY).invoke(
                            gather.outputs().getElement(sectionSlot + OUTPUT_VALID).cast(long[].class),
                            elementCount));
                    body.append(gather.outputs().setElement(sectionSlot + OUTPUT_VALID, grownValid));
                    validVariable = Optional.of(grownValid);
                }
                sectionValid.add(validVariable);
            }

            CodeBlock.Builder copyLoop = blockBuilder();
            Variable start = copyLoop.declare("start", offsets.getElement(position));
            CodeBlock.Builder copy = blockBuilder();
            Variable valueSlab = copy.declare("valueSlab", gather.slabs().getElement(gather.tileSlabs().getElement(gather.i())));
            Variable packedSlot = copy.declare("packedSlot", gather.tileOffsets().getElement(gather.i()).add(constantInt(column.fixedOffset())));
            Variable header = copy.declare("header", boundMethodHandle(GET_INT).invoke(valueSlab, packedSlot));
            Variable length = copy.declare("length", boundMethodHandle(PACKED_LENGTH).invoke(valueSlab, packedSlot));
            Variable chunk = copy.declare("chunk", gather.tileChunks().getElement(gather.i()));
            Variable offset = copy.declare("offset", gather.tileCursors().getElement(gather.i()));

            CodeBlock.Builder readNulls = blockBuilder();
            Variable bitmapBytes = readNulls.declare("bitmapBytes", boundMethodHandle(NULL_BITMAP_BYTES).invoke(length));
            if (rowsValid.isPresent()) {
                readNulls.append(boundMethodHandle(READ_NULLS).invoke(chunk, offset, length, rowsValid.get(), start));
            }
            for (int section = 0; section < kinds.size(); section++) {
                int nullBitmap = column.nullBitmap(section);
                if (nullBitmap >= 0) {
                    readNulls.append(boundMethodHandle(READ_NULLS).invoke(
                            chunk,
                            offset.add(bitmapBytes.multiply(constantInt(nullBitmap))),
                            length,
                            sectionValid.get(section).orElseThrow(),
                            start));
                }
            }
            readNulls.append(offset.set(offset.add(bitmapBytes.multiply(constantInt(column.nullBitmaps())))));
            copy.append(IfStatement.builder()
                    .condition(header.bitwiseAnd(constantInt(HAS_NULLS)).notEqual(constantInt(0)))
                    .then(readNulls.build())
                    .build());
            for (int section = 0; section < kinds.size(); section++) {
                BytecodeExpression read = switch (kinds.get(section)) {
                    case BYTE -> boundMethodHandle(READ_BYTES).invoke(chunk, offset, length, values.get(section), start);
                    case SHORT -> boundMethodHandle(READ_SHORTS).invoke(chunk, offset, length, values.get(section), start);
                    case INT -> boundMethodHandle(READ_INTS).invoke(chunk, offset, length, values.get(section), start);
                    case LONG -> boundMethodHandle(READ_LONGS).invoke(chunk, offset, length, values.get(section), start);
                    case INT128 -> boundMethodHandle(READ_INT128S).invoke(chunk, offset, length, values.get(section), start);
                    case STRING -> boundMethodHandle(READ_STRINGS).invoke(
                            chunk,
                            offset,
                            length,
                            values.get(section),
                            bytes.get(section).orElseThrow(),
                            start);
                };
                copy.append(offset.set(read));
            }
            copy.append(gather.tileCursors().setElement(gather.i(), offset));
            copyLoop.append(IfStatement.builder()
                    .condition(offsets.getElement(position.add(constantInt(1))).greaterThan(start))
                    .then(copy.build())
                    .build());
            body.append(countingLoop(gather.i(), constantInt(0), gather.count(), copyLoop.build()));
        }

        /**
         * The row columns whose nulls a column gathers, innermost first: the rows of which it is the first field, and
         * so on outwards, each with its output validity bitmap, which is null when the row column has no nulls.
         */
        private record NullRows(List<Column> rows, List<Variable> valid)
        {
            /**
             * A statement that runs {@code clearColumn}, then clears the output validity bit at {@code position} of each
             * of these row columns that is null in {@code row}.
             */
            Statement clear(BytecodeExpression clearColumn, RowAccess row, BytecodeExpression position)
            {
                if (rows.isEmpty()) {
                    return clearColumn;
                }
                CodeBlock.Builder block = blockBuilder().append(clearColumn);
                for (int i = 0; i < rows.size(); i++) {
                    block.append(IfStatement.builder()
                            .condition(valid.get(i).isNotNull().and(isNull(row, rows.get(i))))
                            .then(invokeStatic(Bitmap.class, "clear", void.class, valid.get(i), constantInt(0), position))
                            .build());
                }
                return block.build();
            }
        }

        private NullRows declareNullRows(CodeBlock.Builder body, Column column, Parameter outputs)
        {
            List<Column> rows = new ArrayList<>();
            List<Variable> valid = new ArrayList<>();
            Column field = column;
            while (field.parent() >= 0 && field.field() == 0) {
                Column parent = rowLayout.columns().get(field.parent());
                rows.add(parent);
                valid.add(body.declare("rowValid" + parent.index(), outputs.getElement(parent.outputSlot() + OUTPUT_VALID).cast(long[].class)));
                field = parent;
            }
            return new NullRows(rows, valid);
        }

        // shared expressions

        private record BlockAccess(Variable values, Variable direct, Variable mayHaveNull, BytecodeExpression block)
        {
            /**
             * The position in {@link #values()} of {@code position} of the block, which may be a dictionary or run-length
             * encoded block over the values.
             */
            BytecodeExpression valuePosition(BytecodeExpression position)
            {
                return inlineIf(direct, position, block.invoke("getUnderlyingValuePosition", int.class, position));
            }

            /**
             * Whether the value at {@code valuePosition} of {@link #values()} is null.
             */
            BytecodeExpression isNull(BytecodeExpression valuePosition)
            {
                return mayHaveNull.and(values.invoke("isNull", boolean.class, valuePosition));
            }
        }

        private static BlockAccess declareBlockAccess(CodeBlock.Builder body, BytecodeExpression block, Column column)
        {
            Class<? extends ValueBlock> valueBlockType = switch (column.kind()) {
                case LONG, DOUBLE -> LongArrayBlock.class;
                case INT -> IntArrayBlock.class;
                case STRING -> VariableWidthBlock.class;
                case ROW -> RowBlock.class;
                case ARRAY, ARRAY_ROW -> ArrayBlock.class;
                case MAP -> MapBlock.class;
                // a plugin type's value block class may not be visible to the generated class
                case GENERIC -> ValueBlock.class;
            };
            Variable values = body.declare("values", block.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(valueBlockType));
            Variable direct = body.declare("direct", block.instanceOf(ValueBlock.class));
            Variable mayHaveNull = body.declare("mayHaveNull", values.invoke("mayHaveNull", boolean.class));
            return new BlockAccess(values, direct, mayHaveNull, block);
        }

        private record EntryAccess(Variable chunk, Variable index) {}

        private static EntryAccess declareEntry(CodeBlock.Builder body, BytecodeExpression entryChunks, BytecodeExpression entry)
        {
            Variable entryVariable = body.declare("entryIndex", entry);
            Variable chunk = body.declare("chunk", entryChunks.getElement(entryVariable.shiftRightUnsigned(constantInt(CHUNK_SHIFT))));
            Variable index = body.declare("index", boundMethodHandle(WORD_INDEX).invoke(entryVariable));
            return new EntryAccess(chunk, index);
        }

        private record RowAccess(BytecodeExpression slab, BytecodeExpression offset) {}

        private RowAccess declareRow(CodeBlock.Builder body, BytecodeExpression slabs, BytecodeExpression row)
        {
            Variable slab = body.declare("slab", slabs.getElement(row.shiftRightUnsigned(constantInt(rowLayout.shift()))));
            Variable offset = body.declare("rowOffset", row.bitwiseAnd(constantInt(rowLayout.mask())).multiply(constantInt(rowLayout.rowSize())));
            return new RowAccess(slab, offset);
        }

        private static BytecodeExpression isNull(RowAccess row, Column column)
        {
            return boundMethodHandle(IS_NULL).invoke(row.slab(), row.offset().add(constantInt(column.nullByte())), constantInt(column.nullMask()));
        }

        /**
         * The chunk of the variable-width bytes of a sort key column in a row: the chunk of the row's region, or null
         * when the key has none.
         */
        private BytecodeExpression variableChunk(Column key, RowAccess row, BytecodeExpression variableData)
        {
            if (!key.variableWidth()) {
                return constantNull(byte[].class);
            }
            return variableData.invoke("getChunk", byte[].class, row.slab(), row.offset().add(constantInt(rowLayout.rowPointerOffset())));
        }

        /**
         * The offset in its chunk of the variable-width bytes of a sort key column in a row: the start of the row's
         * region, past the bytes of the variable-width keys before it. {@link FlatSortRowLayout#keyVariableOffset}
         * computes the same offset in Java for later string segments, so the two change together.
         */
        private BytecodeExpression variableOffset(Column key, RowAccess row)
        {
            if (!key.variableWidth()) {
                return constantInt(0);
            }
            BytecodeExpression offset = invokeStatic(AppendOnlyVariableWidthData.class, "getChunkOffset", int.class, row.slab(), row.offset().add(constantInt(rowLayout.rowPointerOffset())));
            for (Column column : rowLayout.precedingVariableColumns(key)) {
                BytecodeExpression slot = row.offset().add(constantInt(column.fixedOffset()));
                BytecodeExpression length = switch (column.kind()) {
                    // a null string's slot is zero
                    case STRING -> boundMethodHandle(STRING_SLOT_VARIABLE_BYTES).invoke(row.slab(), slot);
                    case GENERIC -> inlineIf(
                            isNull(row, column),
                            constantInt(0),
                            boundConstant(column.type(), Type.class).invoke("getFlatVariableWidthLength", int.class, row.slab(), slot));
                    case LONG, DOUBLE, INT, ROW, ARRAY, ARRAY_ROW, MAP -> throw new IllegalArgumentException("not a variable-width key column: " + column.kind());
                };
                offset = offset.add(length);
            }
            return offset;
        }

        /**
         * The native value of a {@link ColumnKind#LONG}, {@link ColumnKind#DOUBLE} or {@link ColumnKind#INT} column at
         * {@code position} of its value block.
         */
        private static BytecodeExpression blockValue(Column column, Variable values, BytecodeExpression position)
        {
            return switch (column.kind()) {
                case LONG -> values.invoke("getLong", long.class, position);
                case DOUBLE -> invokeStatic(Double.class, "longBitsToDouble", double.class, values.invoke("getLong", long.class, position));
                case INT -> values.invoke("getInt", int.class, position).cast(long.class);
                case STRING, ROW, ARRAY, ARRAY_ROW, MAP, GENERIC -> throw new IllegalArgumentException("column has no native value: " + column.kind());
            };
        }

        /**
         * The native value of a {@link ColumnKind#LONG}, {@link ColumnKind#DOUBLE} or {@link ColumnKind#INT} column in its
         * slot at {@code slot} of {@code slab}.
         */
        private static BytecodeExpression slotValue(Column column, BytecodeExpression slab, BytecodeExpression slot)
        {
            return switch (column.kind()) {
                case LONG -> boundMethodHandle(GET_LONG).invoke(slab, slot);
                case DOUBLE -> invokeStatic(Double.class, "longBitsToDouble", double.class, boundMethodHandle(GET_LONG).invoke(slab, slot));
                case INT -> boundMethodHandle(GET_INT).invoke(slab, slot).cast(long.class);
                case STRING, ROW, ARRAY, ARRAY_ROW, MAP, GENERIC -> throw new IllegalArgumentException("column has no native value: " + column.kind());
            };
        }

        private MethodHandle nativePrefixOperator(Column column, KeyField field)
        {
            Class<?> javaType = column.type().getJavaType();
            return typeOperators.getSortKeyPrefixOperator(column.type(), prefixOrder(field), simpleConvention(FAIL_ON_NULL, NEVER_NULL))
                    .asType(methodType(long.class, javaType));
        }

        /**
         * The ascending sort order whose sort key prefix operator places unordered values (NaN) where the field's
         * comparison does: first for NULLS FIRST, else last. The field's encoding inverts the prefix for DESC, as the
         * comparison is negated.
         */
        private static SortOrder prefixOrder(KeyField field)
        {
            return field.unorderedFirst() ? ASC_NULLS_FIRST : ASC_NULLS_LAST;
        }

        private static BytecodeExpression encodeField(KeyField field, EntryAccess entry, BytecodeExpression prefix)
        {
            return boundMethodHandle(ENCODE_FIELD).invoke(
                    entry.chunk(),
                    entry.index(),
                    prefix,
                    constantLong(field.invert()),
                    constantInt(field.extractShift()),
                    constantLong(field.nonNullBits0()),
                    constantInt(field.leftShift0()),
                    constantInt(field.rightShift0()),
                    constantLong(field.mask0()),
                    constantLong(field.nonNullBits1()),
                    constantInt(field.shift1()),
                    constantLong(field.mask1()));
        }

        private static BytecodeExpression encodeNullField(KeyField field, EntryAccess entry)
        {
            return boundMethodHandle(ENCODE_NULL_FIELD).invoke(entry.chunk(), entry.index(), constantLong(field.nullBits0()), constantLong(field.nullBits1()));
        }

        private static ForLoop countingLoop(Variable index, BytecodeExpression start, BytecodeExpression end, CodeBlock body)
        {
            return ForLoop.builder()
                    .initialize(index.set(start))
                    .condition(index.lessThan(end))
                    .update(index.increment())
                    .body(body)
                    .build();
        }
    }

    private static String measureColumnName(Column column)
    {
        return "measure" + column.index();
    }

    private static String ingestColumnName(Column column)
    {
        return "ingest" + column.index();
    }

    @UsedByGeneratedCode
    static IllegalArgumentException noPrefixSegment(int startKey)
    {
        return new IllegalArgumentException("no prefix segment starts at sort key %s".formatted(startKey));
    }

    private static MethodHandle writeRunHandle(String name, Class<? extends ValueBlock> valuesType)
    {
        return methodHandle(
                FlatSortPackedValues.class,
                name,
                int.class,
                valuesType,
                Block.class,
                boolean.class,
                Block.class,
                boolean.class,
                int.class,
                int.class,
                int.class,
                byte[].class,
                int.class,
                int.class);
    }

    private static MethodHandle methodHandle(Class<?> clazz, String name, Class<?> returnType, Class<?>... parameterTypes)
    {
        try {
            return MethodHandles.lookup().findStatic(clazz, name, methodType(returnType, parameterTypes));
        }
        catch (ReflectiveOperationException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, e);
        }
    }
}
