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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.FlatSortPackedValues.ElementKind;
import io.trino.spi.Page;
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
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.FixedSizeRecords.slabShift;
import static io.trino.operator.FlatSortPackedValues.nullBitmapBytes;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

/**
 * The fixed-width row of a {@link FlatSortBuffer}: a null bitmap (one bit per column), then, when a column has
 * variable-width data, the 8-byte {@link AppendOnlyVariableWidthData} pointer of the row's variable-width region, then
 * the sort key columns in sort key order, then the other columns. A ROW payload column is decomposed: the row column
 * holds only its null bit, and each field is a column of its own (recursively), placed after it. A field is null in
 * the row slab when its value or any enclosing row is null. Channels are columns {@code 0} to
 * {@code types.size() - 1}; nested fields follow, after their row. Each column has a fixed slot by kind:
 * <ul>
 * <li>{@link ColumnKind#LONG} and {@link ColumnKind#DOUBLE}: the 8 raw bytes of a {@link LongArrayBlock} value.</li>
 * <li>{@link ColumnKind#INT}: the 4 raw bytes of an {@link IntArrayBlock} value.</li>
 * <li>{@link ColumnKind#STRING} (VARCHAR, VARBINARY): the 4-byte slot of Trino's flat format for variable-width
 * types: for a string of at most {@link #SHORT_STRING_MAX_LENGTH} bytes, {@code 0x80 | length} and the bytes;
 * otherwise the big-endian length, with the bytes in the row's region. A longer string of a {@link Column#shareable()}
 * column can instead be a reference, with the top two bits set, to an entry of the buffer's
 * {@link FlatSortSharedStrings}, and then has no bytes in the region.</li>
 * <li>{@link ColumnKind#ROW}: nothing; the null bit, and the fields in their own columns.</li>
 * <li>{@link ColumnKind#ARRAY} (of a fixed-width or string element type), {@link ColumnKind#ARRAY_ROW} (of rows of
 * such fields) and {@link ColumnKind#MAP} (of such keys and values): the element or entry count, with
 * {@link #HAS_NULLS} set when an element, field or map value is null, then for each string section the total bytes of
 * its strings; the {@link FlatSortPackedValues} value is in the row's region.</li>
 * <li>{@link ColumnKind#GENERIC}: the type's own flat format, with the variable part of a variable-width type in the
 * row's region.</li>
 * </ul>
 * The variable-width bytes of a row (long strings, non-empty packed values and the variable parts of generic values)
 * lie back to back in its region, one column after the other in {@link #variableColumns()} order; a null value has
 * none. Ingest writes them, and gather reads them, with a cursor per row that moves through the region column by
 * column, so every variable-width column is visited in that order. A sort key, which is never preceded by a payload
 * column, finds its bytes by skipping those of the variable-width keys before it.
 * <p>
 * The values this layout writes itself, other than the string slots, are little-endian; a generic column keeps its
 * type's flat format. The layout also allocates the per-column output arrays a codec
 * gathers sorted rows into, and builds the output page from them.
 */
final class FlatSortRowLayout
{
    // the longest string kept in its slot, as in Trino's flat format for variable-width types
    static final int SHORT_STRING_MAX_LENGTH = 3;
    // set in the count of a packed slot when an element, a field of an array's rows, or a map value is null
    static final int HAS_NULLS = 1 << 31;
    // The output arrays of a column are at these offsets from its first output slot: its values (the offsets of a
    // string or packed column, the block builder of a generic one), its string bytes, and its validity bitmap. A packed
    // column then has the validity bitmap of the rows of an array of rows, followed by three slots for each section of
    // packed values: the section's values (or string offsets), string bytes and validity bitmap.
    static final int OUTPUT_VALUES = 0;
    static final int OUTPUT_BYTES = 1;
    static final int OUTPUT_VALID = 2;
    static final int OUTPUT_ARRAY_ROW_VALID = 3;
    // a shareable string column instead has the buffer's shared strings here, or null when no row refers to them
    static final int OUTPUT_SHARED_STRINGS = 3;

    private static final int STRING_SLOT_SIZE = Integer.BYTES;
    private static final int SHORT_STRING_FLAG = 0x80;
    private static final int SHORT_STRING_LENGTH_MASK = 0x7F;
    private static final int OUTPUT_SECTION_SLOTS = 3;
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_BE_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, BIG_ENDIAN);
    // the bytes a page builder accounts per value: the block's size per position for a fixed-width value; the offset
    // and null flag for a variable-width value, whose own bytes are counted separately
    private static final int LONG_OUTPUT_BYTES = LongArrayBlock.SIZE_IN_BYTES_PER_POSITION;
    private static final int INT_OUTPUT_BYTES = IntArrayBlock.SIZE_IN_BYTES_PER_POSITION;
    static final int VARIABLE_WIDTH_OUTPUT_BYTES = Integer.BYTES + Byte.BYTES;

    enum ColumnKind
    {
        LONG,
        DOUBLE,
        INT,
        STRING,
        ROW,
        // ARRAY of fixed-width or string elements: one section of packed values
        ARRAY,
        // ARRAY of ROW of fixed-width or string fields: a section per field, and the nulls of the rows
        ARRAY_ROW,
        // MAP of fixed-width or string keys and values: the section of keys, then the section of values
        MAP,
        GENERIC,
    }

    /**
     * A channel ({@code parent} -1) or a field of a ROW column: {@code fields} are the columns of a ROW column's fields,
     * {@code field} is the index of this column in its parent row, {@code sectionKinds} are the kinds of the sections of
     * a packed column, {@code shareable} is whether rows can refer to a string of the column that is stored once for all
     * of them (a string channel that is not a sort key), and {@code outputSlot} is the first of the column's slots in the
     * output arrays.
     */
    record Column(
            int index,
            int channel,
            int parent,
            int field,
            Type type,
            ColumnKind kind,
            List<Integer> fields,
            List<ElementKind> sectionKinds,
            boolean shareable,
            int fixedOffset,
            int outputSlot)
    {
        Column
        {
            requireNonNull(type, "type is null");
            requireNonNull(kind, "kind is null");
            fields = ImmutableList.copyOf(requireNonNull(fields, "fields is null"));
            sectionKinds = ImmutableList.copyOf(requireNonNull(sectionKinds, "sectionKinds is null"));
            checkArgument(!shareable || (kind == ColumnKind.STRING && parent < 0), "a shareable column must be a string channel");
        }

        public boolean packed()
        {
            return kind == ColumnKind.ARRAY || kind == ColumnKind.ARRAY_ROW || kind == ColumnKind.MAP;
        }

        /**
         * For a packed column, the offset within its slot of the total string bytes of section {@code section}.
         */
        public int stringBytesOffset(int section)
        {
            checkArgument(sectionKinds.get(section) == ElementKind.STRING, "section %s is not a string section: %s", section, sectionKinds);
            int offset = Integer.BYTES;
            for (int i = 0; i < section; i++) {
                if (sectionKinds.get(i) == ElementKind.STRING) {
                    offset += Integer.BYTES;
                }
            }
            return offset;
        }

        /**
         * For a packed column, the number of null bitmaps of a value with a null: one each for the rows of an array of
         * rows and each field of them, the elements of an array, or the values of a map.
         */
        public int nullBitmaps()
        {
            return switch (kind) {
                case ARRAY, MAP -> 1;
                case ARRAY_ROW -> sectionKinds.size() + 1;
                case LONG, DOUBLE, INT, STRING, ROW, GENERIC -> throw new IllegalArgumentException("column is not packed: " + kind);
            };
        }

        /**
         * For a packed column, the index of the null bitmap of section {@code section}, or -1 when its values are never
         * null (map keys).
         */
        public int nullBitmap(int section)
        {
            return switch (kind) {
                case ARRAY -> 0;
                case ARRAY_ROW -> section + 1;
                case MAP -> section - 1;
                case LONG, DOUBLE, INT, STRING, ROW, GENERIC -> throw new IllegalArgumentException("column is not packed: " + kind);
            };
        }

        /**
         * The first output slot of section {@code section} of a packed column.
         */
        public int sectionSlot(int section)
        {
            return outputSlot + OUTPUT_ARRAY_ROW_VALID + 1 + section * OUTPUT_SECTION_SLOTS;
        }

        private int outputSlotCount()
        {
            if (packed()) {
                return OUTPUT_ARRAY_ROW_VALID + 1 + sectionKinds.size() * OUTPUT_SECTION_SLOTS;
            }
            if (shareable) {
                return OUTPUT_SHARED_STRINGS + 1;
            }
            return OUTPUT_VALID + 1;
        }

        public int nullByte()
        {
            return index >>> 3;
        }

        public int nullMask()
        {
            return 1 << (index & 7);
        }

        /**
         * Whether the column has bytes in the row's variable-width region, and its output grows with its values:
         * strings, arrays, maps and variable-width generic values.
         */
        public boolean variableWidth()
        {
            return isVariableWidth(kind, type);
        }
    }

    private record ColumnSpec(int channel, int parent, int field, Type type, ColumnKind kind, List<Integer> fields, List<ElementKind> sectionKinds) {}

    private final List<Type> types;
    private final List<Column> columns;
    private final List<Column> variableColumns;
    private final List<Column> copyOrder;
    // per column, the variable-width columns before it in a row's region
    private final List<List<Column>> precedingVariableColumns;
    private final int rowPointerOffset;
    private final int rowSize;
    private final int shift;
    private final int mask;
    private final long fixedOutputBytesPerRow;
    private final int outputSlots;

    FlatSortRowLayout(List<Type> types, List<Integer> sortChannels)
    {
        this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
        for (int channel : sortChannels) {
            checkArgument(channel >= 0 && channel < types.size(), "sort channel %s is not a channel of %s", channel, types);
        }
        Set<Integer> keyChannels = ImmutableSet.copyOf(sortChannels);
        List<ColumnSpec> specs = new ArrayList<>();
        for (int channel = 0; channel < types.size(); channel++) {
            Type type = types.get(channel);
            ColumnKind kind = keyChannels.contains(channel) ? columnKind(type) : payloadKind(type);
            specs.add(new ColumnSpec(channel, -1, -1, type, kind, new ArrayList<>(), packedSectionKinds(type, kind)));
        }
        for (int channel = 0; channel < types.size(); channel++) {
            addFields(specs, channel);
        }

        int[] fixedOffsets = new int[specs.size()];
        int offset = nullBitmapBytes(specs.size());
        int rowPointerOffset = -1;
        if (specs.stream().anyMatch(spec -> isVariableWidth(spec.kind(), spec.type()))) {
            rowPointerOffset = offset;
            offset += AppendOnlyVariableWidthData.POINTER_SIZE;
        }
        // the columns in the order of their slots, which is also the order of their bytes in a row's region
        List<Integer> slotOrder = new ArrayList<>();
        for (int channel : keyChannels) {
            offset = place(specs, channel, fixedOffsets, offset, slotOrder);
        }
        for (int channel = 0; channel < types.size(); channel++) {
            if (!keyChannels.contains(channel)) {
                offset = place(specs, channel, fixedOffsets, offset, slotOrder);
            }
        }
        ImmutableList.Builder<Column> columns = ImmutableList.builder();
        long fixedOutputBytes = 0;
        int outputSlot = 0;
        for (int index = 0; index < specs.size(); index++) {
            ColumnSpec spec = specs.get(index);
            // TODO: share repeated strings of the fields of decomposed ROW columns, and of CHAR and JSON columns, which are
            //  still copied into every row
            boolean shareable = spec.kind() == ColumnKind.STRING && spec.parent() < 0 && !keyChannels.contains(spec.channel());
            Column column = new Column(
                    index,
                    spec.channel(),
                    spec.parent(),
                    spec.field(),
                    spec.type(),
                    spec.kind(),
                    spec.fields(),
                    spec.sectionKinds(),
                    shareable,
                    fixedOffsets[index],
                    outputSlot);
            columns.add(column);
            outputSlot += column.outputSlotCount();
            fixedOutputBytes += switch (spec.kind()) {
                case LONG, DOUBLE -> LONG_OUTPUT_BYTES;
                case INT -> INT_OUTPUT_BYTES;
                case STRING, ARRAY, ARRAY_ROW, MAP -> VARIABLE_WIDTH_OUTPUT_BYTES;
                case ROW -> Byte.BYTES;
                case GENERIC -> spec.type().getFlatFixedSize() + Byte.BYTES;
            };
        }
        this.columns = columns.build();
        this.variableColumns = slotOrder.stream().map(this.columns::get).filter(Column::variableWidth).collect(toImmutableList());
        this.copyOrder = Stream.concat(this.columns.stream().filter(column -> !column.variableWidth()), variableColumns.stream()).collect(toImmutableList());
        // the slots of the keys come first, so only keys, which are never packed, precede a key's bytes
        this.precedingVariableColumns = this.columns.stream()
                .map(column -> variableColumns.subList(0, max(0, variableColumns.indexOf(column))))
                .collect(toImmutableList());
        this.rowPointerOffset = rowPointerOffset;
        this.outputSlots = outputSlot;
        this.rowSize = max(1, offset);
        this.shift = slabShift(rowSize);
        this.mask = (1 << shift) - 1;
        this.fixedOutputBytesPerRow = fixedOutputBytes;
    }

    /**
     * Appends the field columns of a ROW column, then theirs.
     */
    private static void addFields(List<ColumnSpec> specs, int index)
    {
        ColumnSpec spec = specs.get(index);
        if (spec.kind() != ColumnKind.ROW) {
            return;
        }
        List<RowType.Field> fields = ((RowType) spec.type()).getFields();
        for (int field = 0; field < fields.size(); field++) {
            Type fieldType = fields.get(field).getType();
            spec.fields().add(specs.size());
            ColumnKind kind = payloadKind(fieldType);
            specs.add(new ColumnSpec(spec.channel(), index, field, fieldType, kind, new ArrayList<>(), packedSectionKinds(fieldType, kind)));
        }
        // the recursion appends to the specs and to the fields of the field's spec, never to these fields
        for (int field : spec.fields()) {
            addFields(specs, field);
        }
    }

    /**
     * Assigns the slot of a column at {@code offset}, then those of its fields, appends them to {@code slotOrder}, and
     * returns the offset after them.
     */
    private static int place(List<ColumnSpec> specs, int index, int[] fixedOffsets, int offset, List<Integer> slotOrder)
    {
        ColumnSpec spec = specs.get(index);
        fixedOffsets[index] = offset;
        slotOrder.add(index);
        offset += fixedSize(spec.type(), spec.kind(), spec.sectionKinds());
        for (int field : spec.fields()) {
            offset = place(specs, field, fixedOffsets, offset, slotOrder);
        }
        return offset;
    }

    private static boolean isVariableWidth(ColumnKind kind, Type type)
    {
        return switch (kind) {
            case STRING, ARRAY, ARRAY_ROW, MAP -> true;
            case GENERIC -> type.isFlatVariableWidth();
            case LONG, DOUBLE, INT, ROW -> false;
        };
    }

    /**
     * The kind of a sort key column, whose value is stored whole, or of a payload column that is neither decomposed
     * into fields nor packed.
     */
    private static ColumnKind columnKind(Type type)
    {
        if (isByteString(type)) {
            return ColumnKind.STRING;
        }
        Class<?> valueBlockType = type.getValueBlockType();
        Class<?> javaType = type.getJavaType();
        if (valueBlockType == LongArrayBlock.class && javaType == long.class && type.getFlatFixedSize() == Long.BYTES) {
            return ColumnKind.LONG;
        }
        if (valueBlockType == LongArrayBlock.class && javaType == double.class && type.getFlatFixedSize() == Long.BYTES) {
            return ColumnKind.DOUBLE;
        }
        if (valueBlockType == IntArrayBlock.class && javaType == long.class && type.getFlatFixedSize() == Integer.BYTES) {
            return ColumnKind.INT;
        }
        return ColumnKind.GENERIC;
    }

    private static ColumnKind payloadKind(Type type)
    {
        // the nulls of a row column are gathered with its first field, so a row with no fields is stored whole
        if (type instanceof RowType rowType && type.getValueBlockType() == RowBlock.class && !rowType.getFields().isEmpty()) {
            return ColumnKind.ROW;
        }
        if (type instanceof ArrayType arrayType && type.getValueBlockType() == ArrayBlock.class) {
            Type elementType = arrayType.getElementType();
            if (ElementKind.of(elementType).isPresent()) {
                return ColumnKind.ARRAY;
            }
            if (elementType instanceof RowType rowType && rowType.getValueBlockType() == RowBlock.class && rowFieldKinds(rowType).isPresent()) {
                return ColumnKind.ARRAY_ROW;
            }
            return ColumnKind.GENERIC;
        }
        if (type instanceof MapType mapType && type.getValueBlockType() == MapBlock.class
                && ElementKind.of(mapType.getKeyType()).isPresent() && ElementKind.of(mapType.getValueType()).isPresent()) {
            return ColumnKind.MAP;
        }
        return columnKind(type);
    }

    /**
     * The element kinds of the fields of a row type, or empty when it has no fields or a field has no element kind.
     */
    private static Optional<List<ElementKind>> rowFieldKinds(RowType rowType)
    {
        if (rowType.getFields().isEmpty()) {
            return Optional.empty();
        }
        ImmutableList.Builder<ElementKind> kinds = ImmutableList.builder();
        for (Type fieldType : rowType.getFieldTypes()) {
            Optional<ElementKind> kind = ElementKind.of(fieldType);
            if (kind.isEmpty()) {
                return Optional.empty();
            }
            kinds.add(kind.get());
        }
        return Optional.of(kinds.build());
    }

    /**
     * The kinds of the sections of a packed column: the elements of an array, the fields of an array's rows, or the
     * keys and values of a map.
     */
    private static List<ElementKind> packedSectionKinds(Type type, ColumnKind kind)
    {
        return switch (kind) {
            case ARRAY -> ImmutableList.of(ElementKind.of(((ArrayType) type).getElementType()).orElseThrow());
            case ARRAY_ROW -> rowFieldKinds((RowType) ((ArrayType) type).getElementType()).orElseThrow();
            case MAP -> ImmutableList.of(ElementKind.of(((MapType) type).getKeyType()).orElseThrow(), ElementKind.of(((MapType) type).getValueType()).orElseThrow());
            case LONG, DOUBLE, INT, STRING, ROW, GENERIC -> ImmutableList.of();
        };
    }

    private static int fixedSize(Type type, ColumnKind kind, List<ElementKind> sectionKinds)
    {
        return switch (kind) {
            case LONG, DOUBLE -> Long.BYTES;
            case INT -> Integer.BYTES;
            case STRING -> STRING_SLOT_SIZE;
            case ROW -> 0;
            case ARRAY, ARRAY_ROW, MAP -> packedSlotSize(sectionKinds);
            case GENERIC -> type.getFlatFixedSize();
        };
    }

    /**
     * The slot of a packed column: the count, and the total bytes of each string section.
     */
    private static int packedSlotSize(List<ElementKind> sectionKinds)
    {
        return Integer.BYTES + stringSections(sectionKinds) * Integer.BYTES;
    }

    private static int stringSections(List<ElementKind> sectionKinds)
    {
        return (int) sectionKinds.stream().filter(kind -> kind == ElementKind.STRING).count();
    }

    /**
     * Whether values of the type are stored and sorted as byte strings: VARCHAR and VARBINARY.
     */
    static boolean isByteString(Type type)
    {
        return type instanceof VarcharType || type instanceof VarbinaryType;
    }

    public List<Type> types()
    {
        return types;
    }

    /**
     * Every column: the channels in channel order, then the nested fields of ROW columns.
     */
    public List<Column> columns()
    {
        return columns;
    }

    /**
     * The ROW columns enclosing a nested field, outermost first; empty for a channel.
     */
    public List<Column> enclosingRows(Column column)
    {
        List<Column> rows = new ArrayList<>();
        for (int parent = column.parent(); parent >= 0; parent = columns.get(parent).parent()) {
            rows.addFirst(columns.get(parent));
        }
        return rows;
    }

    /**
     * The variable-width columns, in the order of their bytes in a row's region: ingest writes them, and gather reads
     * them, in this order.
     */
    public List<Column> variableColumns()
    {
        return variableColumns;
    }

    /**
     * Every column, in the order ingest copies them into the rows and gather copies them out: the fixed-width columns,
     * then the variable-width columns in {@link #variableColumns()} order, so the cursor of each row moves through its
     * region in order.
     */
    public List<Column> copyOrder()
    {
        return copyOrder;
    }

    /**
     * Whether a row has a variable-width region, at {@link #rowPointerOffset()}. A column then has output that grows with
     * its values, so pages are also sized by {@link #variableOutputBytes}.
     */
    public boolean hasVariableWidthData()
    {
        return rowPointerOffset >= 0;
    }

    /**
     * The offset in the row of the pointer of its variable-width region.
     */
    public int rowPointerOffset()
    {
        checkState(hasVariableWidthData(), "the rows have no variable-width data");
        return rowPointerOffset;
    }

    /**
     * The variable-width columns whose bytes precede those of {@code key}, a variable-width sort key column, in a row's
     * region: the variable-width keys before it.
     */
    public List<Column> precedingVariableColumns(Column key)
    {
        return precedingVariableColumns.get(key.index());
    }

    /**
     * The offset in its chunk of the variable-width bytes of {@code key}, a variable-width sort key column, in the row
     * at {@code rowOffset} of {@code slab}. The bytes start there when the value is not null and has bytes outside its
     * slot. The generated codec computes the same offset for prefix encoding and comparisons
     * ({@code FlatSortCodecCompiler.CodecGenerator.variableOffset}), so the two change together.
     */
    public int keyVariableOffset(byte[] slab, int rowOffset, Column key)
    {
        int offset = AppendOnlyVariableWidthData.getChunkOffset(slab, rowOffset + rowPointerOffset);
        for (Column column : precedingVariableColumns(key)) {
            int slot = rowOffset + column.fixedOffset();
            if (column.kind() == ColumnKind.STRING) {
                offset += stringSlotVariableBytes(slab, slot);
            }
            else if (!isNull(slab, rowOffset + column.nullByte(), column.nullMask())) {
                offset += column.type().getFlatVariableWidthLength(slab, slot);
            }
        }
        return offset;
    }

    public int rowSize()
    {
        return rowSize;
    }

    /**
     * The shift that turns a row id into the index of its slab, in a {@link FixedSizeRecords} of
     * {@link #rowSize()}-byte rows.
     */
    public int shift()
    {
        return shift;
    }

    /**
     * The mask that turns a row id into its index within its slab.
     */
    public int mask()
    {
        return mask;
    }

    /**
     * Bytes a page builder accounts per output row for the fixed parts of every column.
     */
    public long fixedOutputBytesPerRow()
    {
        return fixedOutputBytesPerRow;
    }

    /**
     * Allocates the output arrays of a page of at most {@code capacity} rows. A column gets a validity bitmap only
     * when {@code mayHaveNull} says one of its values may be null, and a string or packed column starts with room for
     * about {@code variableBytes[column]} bytes of values. A column with references gets the shared strings.
     */
    Object[] beginOutput(int capacity, boolean[] mayHaveNull, int[] variableBytes, FlatSortSharedStrings sharedStrings)
    {
        Object[] outputs = new Object[outputSlots];
        for (Column column : columns) {
            int slot = column.outputSlot();
            int bytes = variableBytes[column.index()];
            switch (column.kind()) {
                case LONG, DOUBLE -> outputs[slot + OUTPUT_VALUES] = new long[capacity];
                case INT -> outputs[slot + OUTPUT_VALUES] = new int[capacity];
                case STRING -> {
                    outputs[slot + OUTPUT_VALUES] = new int[capacity + 1];
                    outputs[slot + OUTPUT_BYTES] = new byte[max(16, bytes)];
                    if (sharedStrings.hasReferences(column)) {
                        outputs[slot + OUTPUT_SHARED_STRINGS] = sharedStrings;
                    }
                }
                case ROW -> {}
                case ARRAY, ARRAY_ROW, MAP -> beginPackedOutput(outputs, column, capacity, bytes);
                case GENERIC -> outputs[slot + OUTPUT_VALUES] = column.type().createBlockBuilder(null, capacity);
            }
            if (column.kind() != ColumnKind.GENERIC && mayHaveNull[column.index()]) {
                outputs[slot + OUTPUT_VALID] = Bitmap.allocateWords(capacity, true);
            }
        }
        return outputs;
    }

    private static void beginPackedOutput(Object[] outputs, Column column, int capacity, int bytes)
    {
        int bytesPerElement = 0;
        for (ElementKind kind : column.sectionKinds()) {
            bytesPerElement += kind.width();
        }
        int stringSections = stringSections(column.sectionKinds());
        int elements;
        int stringBytes = 0;
        if (stringSections == 0) {
            elements = max(16, bytes / bytesPerElement);
        }
        else {
            // the estimate is mostly the bytes of the strings, so it gives no element count; the arrays grow when short
            elements = max(16, 2 * capacity);
            stringBytes = max(16, bytes / stringSections);
        }
        outputs[column.outputSlot() + OUTPUT_VALUES] = new int[capacity + 1];
        if (column.kind() == ColumnKind.ARRAY_ROW) {
            outputs[column.outputSlot() + OUTPUT_ARRAY_ROW_VALID] = newValidWords(elements);
        }
        for (int section = 0; section < column.sectionKinds().size(); section++) {
            int slot = column.sectionSlot(section);
            outputs[slot + OUTPUT_VALUES] = switch (column.sectionKinds().get(section)) {
                case BYTE -> new byte[elements];
                case SHORT -> new short[elements];
                case INT -> new int[elements];
                case LONG -> new long[elements];
                case INT128 -> new long[2 * elements];
                case STRING -> new int[elements + 1];
            };
            if (column.sectionKinds().get(section) == ElementKind.STRING) {
                outputs[slot + OUTPUT_BYTES] = new byte[stringBytes];
            }
            if (column.nullBitmap(section) >= 0) {
                outputs[slot + OUTPUT_VALID] = newValidWords(elements);
            }
        }
    }

    /**
     * Bytes a page builder accounts for the variable-width parts of the rows {@code [from, to)} of a tile, given by
     * slab and offset: the bytes of strings, the elements of packed values (and their string bytes), and the variable
     * part of generic values. Null values have none.
     */
    long variableOutputBytes(byte[][] slabs, FlatSortSharedStrings sharedStrings, int[] tileSlabs, int[] tileOffsets, int from, int to)
    {
        long bytes = 0;
        for (Column column : variableColumns) {
            int fixedOffset = column.fixedOffset();
            switch (column.kind()) {
                case STRING -> {
                    if (sharedStrings.hasReferences(column)) {
                        bytes += sharedStrings.outputBytes(slabs, tileSlabs, tileOffsets, fixedOffset, from, to);
                    }
                    else {
                        // a null string has length 0
                        for (int i = from; i < to; i++) {
                            bytes += stringLength(slabs[tileSlabs[i]], tileOffsets[i] + fixedOffset);
                        }
                    }
                }
                case ARRAY, ARRAY_ROW, MAP -> {
                    // a null packed value has no elements and no string bytes
                    long bytesPerElement = column.kind() == ColumnKind.ARRAY_ROW ? Byte.BYTES : 0;
                    for (ElementKind kind : column.sectionKinds()) {
                        bytesPerElement += kind.outputBytesPerElement();
                    }
                    for (int i = from; i < to; i++) {
                        bytes += packedLength(slabs[tileSlabs[i]], tileOffsets[i] + fixedOffset) * bytesPerElement;
                    }
                    for (int section = 0; section < column.sectionKinds().size(); section++) {
                        if (column.sectionKinds().get(section) == ElementKind.STRING) {
                            int stringBytesOffset = fixedOffset + column.stringBytesOffset(section);
                            for (int i = from; i < to; i++) {
                                bytes += (int) INT_HANDLE.get(slabs[tileSlabs[i]], tileOffsets[i] + stringBytesOffset);
                            }
                        }
                    }
                }
                case GENERIC -> {
                    Type type = column.type();
                    for (int i = from; i < to; i++) {
                        byte[] slab = slabs[tileSlabs[i]];
                        int rowOffset = tileOffsets[i];
                        if (!isNull(slab, rowOffset + column.nullByte(), column.nullMask())) {
                            bytes += type.getFlatVariableWidthLength(slab, rowOffset + fixedOffset);
                        }
                    }
                }
                case LONG, DOUBLE, INT, ROW -> throw new IllegalStateException("not a variable-width column: " + column.kind());
            }
        }
        return bytes;
    }

    Page buildPage(Object[] outputs, int positionCount)
    {
        // fields follow their row, so building from the last column builds the fields of a row before it
        Block[] blocks = new Block[columns.size()];
        for (int index = columns.size() - 1; index >= 0; index--) {
            blocks[index] = buildBlock(columns.get(index), outputs, positionCount, blocks);
        }
        return new Page(positionCount, Arrays.copyOf(blocks, types.size()));
    }

    private static Block buildBlock(Column column, Object[] outputs, int positionCount, Block[] blocks)
    {
        int slot = column.outputSlot();
        Optional<long[]> valid = validity((long[]) outputs[slot + OUTPUT_VALID], positionCount);
        return switch (column.kind()) {
            case LONG, DOUBLE -> new LongArrayBlock(positionCount, valid, (long[]) outputs[slot + OUTPUT_VALUES]);
            case INT -> new IntArrayBlock(positionCount, valid, (int[]) outputs[slot + OUTPUT_VALUES]);
            case STRING -> {
                int[] offsets = (int[]) outputs[slot + OUTPUT_VALUES];
                Slice slice = Slices.wrappedBuffer((byte[]) outputs[slot + OUTPUT_BYTES], 0, offsets[positionCount]);
                yield new VariableWidthBlock(positionCount, slice, offsets, valid);
            }
            case ROW -> {
                Block[] fieldBlocks = new Block[column.fields().size()];
                for (int field = 0; field < fieldBlocks.length; field++) {
                    fieldBlocks[field] = blocks[column.fields().get(field)];
                }
                yield RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, valid, fieldBlocks);
            }
            case ARRAY, ARRAY_ROW, MAP -> {
                int[] offsets = (int[]) outputs[slot + OUTPUT_VALUES];
                int elementCount = offsets[positionCount];
                Block[] sections = new Block[column.sectionKinds().size()];
                for (int section = 0; section < sections.length; section++) {
                    sections[section] = buildSectionBlock(column.sectionKinds().get(section), outputs, column.sectionSlot(section), elementCount);
                }
                yield switch (column.kind()) {
                    case ARRAY -> ArrayBlock.fromElementBlock(positionCount, valid, offsets, sections[0]);
                    case ARRAY_ROW -> {
                        Optional<long[]> rowValid = validity((long[]) outputs[slot + OUTPUT_ARRAY_ROW_VALID], elementCount);
                        Block rows = RowBlock.fromNotNullSuppressedFieldBlocks(elementCount, rowValid, sections);
                        yield ArrayBlock.fromElementBlock(positionCount, valid, offsets, rows);
                    }
                    // the hash tables are built when a lookup first needs them
                    case MAP -> MapBlock.fromKeyValueBlock(valid, offsets, positionCount, sections[0], sections[1], (MapType) column.type());
                    case LONG, DOUBLE, INT, STRING, ROW, GENERIC -> throw new IllegalStateException("not a packed column: " + column.kind());
                };
            }
            case GENERIC -> ((BlockBuilder) outputs[slot + OUTPUT_VALUES]).build();
        };
    }

    private static Block buildSectionBlock(ElementKind kind, Object[] outputs, int slot, int elementCount)
    {
        Optional<long[]> valid = validity((long[]) outputs[slot + OUTPUT_VALID], elementCount);
        Object values = outputs[slot + OUTPUT_VALUES];
        return switch (kind) {
            case BYTE -> new ByteArrayBlock(elementCount, valid, (byte[]) values);
            case SHORT -> new ShortArrayBlock(elementCount, valid, (short[]) values);
            case INT -> new IntArrayBlock(elementCount, valid, (int[]) values);
            case LONG -> new LongArrayBlock(elementCount, valid, (long[]) values);
            case INT128 -> new Int128ArrayBlock(elementCount, valid, (long[]) values);
            case STRING -> {
                int[] offsets = (int[]) values;
                Slice slice = Slices.wrappedBuffer((byte[]) outputs[slot + OUTPUT_BYTES], 0, offsets[elementCount]);
                yield new VariableWidthBlock(elementCount, slice, offsets, valid);
            }
        };
    }

    /**
     * The validity bitmap of {@code positionCount} values, if one of them is null.
     */
    private static Optional<long[]> validity(long[] valid, int positionCount)
    {
        if (!Bitmap.hasUnsetBit(valid, 0, positionCount)) {
            return Optional.empty();
        }
        return Optional.of(valid);
    }

    @UsedByGeneratedCode
    static long getLong(byte[] slab, int offset)
    {
        return (long) LONG_HANDLE.get(slab, offset);
    }

    @UsedByGeneratedCode
    static void setLong(byte[] slab, int offset, long value)
    {
        LONG_HANDLE.set(slab, offset, value);
    }

    @UsedByGeneratedCode
    static int getInt(byte[] slab, int offset)
    {
        return (int) INT_HANDLE.get(slab, offset);
    }

    @UsedByGeneratedCode
    static void setInt(byte[] slab, int offset, int value)
    {
        INT_HANDLE.set(slab, offset, value);
    }

    @UsedByGeneratedCode
    static boolean isNull(byte[] slab, int nullByteOffset, int nullMask)
    {
        return (slab[nullByteOffset] & nullMask) != 0;
    }

    @UsedByGeneratedCode
    static void setNull(byte[] slab, int nullByteOffset, int nullMask)
    {
        slab[nullByteOffset] |= (byte) nullMask;
    }

    /**
     * The first position in {@code [from, to)} whose bit at {@code rawOffset + position} of the validity bitmap
     * {@code valid} is unset, or {@code to}.
     */
    @UsedByGeneratedCode
    static int nextUnset(long[] valid, int rawOffset, int from, int to)
    {
        int position = from;
        while (position < to) {
            int bit = rawOffset + position;
            // the unset bits of the word from this position on
            long unset = ~valid[bit >>> 6] >>> (bit & 63);
            if (unset != 0) {
                return min(to, position + Long.numberOfTrailingZeros(unset));
            }
            position += 64 - (bit & 63);
        }
        return to;
    }

    static int getStringSlot(byte[] slab, int slot)
    {
        return (int) INT_BE_HANDLE.get(slab, slot);
    }

    static void setStringSlot(byte[] slab, int slot, int value)
    {
        INT_BE_HANDLE.set(slab, slot, value);
    }

    /**
     * The value of the string slot of a string of at most {@link #SHORT_STRING_MAX_LENGTH} bytes, as
     * {@link #writeString} writes it.
     */
    static int shortStringSlot(byte[] bytes, int start, int length)
    {
        int value = (SHORT_STRING_FLAG | length) << 24;
        for (int i = 0; i < length; i++) {
            value |= (bytes[start + i] & 0xFF) << (16 - 8 * i);
        }
        return value;
    }

    /**
     * The length of the short string in a string slot of value {@code value}.
     */
    static int shortStringSlotLength(int value)
    {
        return (value >>> 24) & SHORT_STRING_LENGTH_MASK;
    }

    /**
     * The length of the string in the string slot at {@code slot}, which is not a reference; 0 for a null string, whose
     * slot is zero.
     */
    @UsedByGeneratedCode
    static int stringLength(byte[] slab, int slot)
    {
        int length = (int) INT_BE_HANDLE.get(slab, slot);
        if (length < 0) {
            return shortStringSlotLength(length);
        }
        return length;
    }

    /**
     * The bytes the string in the string slot at {@code slot} has in its row's region: its length, unless it is short
     * or null.
     */
    @UsedByGeneratedCode
    static int stringSlotVariableBytes(byte[] slab, int slot)
    {
        // a short string's slot reads as a negative length
        return max(0, (int) INT_BE_HANDLE.get(slab, slot));
    }

    /**
     * The bytes the string at {@code position} of {@code block} takes in its row's region.
     */
    @UsedByGeneratedCode
    static int stringBlockVariableBytes(VariableWidthBlock block, int position)
    {
        int length = block.getSliceLength(position);
        if (length <= SHORT_STRING_MAX_LENGTH) {
            return 0;
        }
        return length;
    }

    /**
     * Writes a string of {@code length} bytes at {@code start} of {@code rawBytes} into the string slot at {@code slot},
     * with its bytes, unless it is short, at {@code cursor} of {@code chunk}, and returns the cursor after them.
     */
    private static int writeString(byte[] rawBytes, int start, int length, byte[] slab, int slot, byte[] chunk, int cursor)
    {
        if (length <= SHORT_STRING_MAX_LENGTH) {
            slab[slot] = (byte) (length | SHORT_STRING_FLAG);
            System.arraycopy(rawBytes, start, slab, slot + 1, length);
            return cursor;
        }
        INT_BE_HANDLE.set(slab, slot, length);
        System.arraycopy(rawBytes, start, chunk, cursor, length);
        return cursor + length;
    }

    /**
     * Writes the string at {@code position} of {@code block} into the string slot at {@code slot} of the row at
     * {@code rowPosition} of the page, with its bytes at the row's cursor, and returns its length.
     */
    @UsedByGeneratedCode
    static int writeString(VariableWidthBlock block, int position, byte[] slab, int slot, byte[][] rowChunks, int[] rowCursors, int rowPosition)
    {
        Slice raw = block.getRawSlice();
        int start = raw.byteArrayOffset() + block.getRawSliceOffset(position);
        int length = block.getSliceLength(position);
        rowCursors[rowPosition] = writeString(raw.byteArray(), start, length, slab, slot, rowChunks[rowPosition], rowCursors[rowPosition]);
        return length;
    }

    /**
     * For each of the {@code positionCount} strings of {@code block}, adds the bytes the string takes in its row's region
     * to {@code rowSizes}. {@code values} is the value block under {@code block}, and {@code direct} is whether
     * {@code block} is {@code values} itself rather than a dictionary or run over it.
     */
    @UsedByGeneratedCode
    static void measureStrings(Block block, VariableWidthBlock values, boolean direct, int positionCount, int[] rowSizes)
    {
        int[] offsets = values.getRawOffsets();
        int base = values.getRawArrayBase();
        long[] valid = values.getRawValueIsValid();
        for (int position = 0; position < positionCount; position++) {
            int valuePosition = direct ? position : block.getUnderlyingValuePosition(position);
            if (valid != null && !Bitmap.isSet(valid, base, valuePosition)) {
                continue;
            }
            int length = offsets[base + valuePosition + 1] - offsets[base + valuePosition];
            if (length > SHORT_STRING_MAX_LENGTH) {
                rowSizes[position] = addExact(rowSizes[position], length);
            }
        }
    }

    /**
     * Writes the {@code positionCount} strings of {@code block}, whose values are {@code values}, into the string slots at
     * {@code slotOffset} of rows {@code firstRow} on, with their bytes at the cursors of the rows, setting the null bit
     * of the null ones, and returns the bytes of the strings. {@code direct} is whether {@code block} is {@code values}
     * itself rather than a dictionary or run over it.
     */
    @UsedByGeneratedCode
    static long ingestStrings(
            Block block,
            VariableWidthBlock values,
            boolean direct,
            int positionCount,
            byte[][] slabs,
            int shift,
            int mask,
            int rowSize,
            int firstRow,
            int slotOffset,
            int nullByte,
            int nullMask,
            byte[][] rowChunks,
            int[] rowCursors)
    {
        Slice raw = values.getRawSlice();
        byte[] rawBytes = raw.byteArray();
        int rawBytesOffset = raw.byteArrayOffset();
        int[] offsets = values.getRawOffsets();
        int base = values.getRawArrayBase();
        long[] valid = values.getRawValueIsValid();
        long bytes = 0;
        for (int position = 0; position < positionCount; position++) {
            int row = firstRow + position;
            byte[] slab = slabs[row >>> shift];
            int rowOffset = (row & mask) * rowSize;
            int valuePosition = direct ? position : block.getUnderlyingValuePosition(position);
            if (valid != null && !Bitmap.isSet(valid, base, valuePosition)) {
                setNull(slab, rowOffset + nullByte, nullMask);
                continue;
            }
            int start = offsets[base + valuePosition];
            int length = offsets[base + valuePosition + 1] - start;
            rowCursors[position] = writeString(rawBytes, rawBytesOffset + start, length, slab, rowOffset + slotOffset, rowChunks[position], rowCursors[position]);
            bytes += length;
        }
        return bytes;
    }

    /**
     * Compares two strings as unsigned bytes, each given by its string slot and, for a string that is not short, the
     * chunk and offset of its bytes.
     */
    @UsedByGeneratedCode
    static long compareStrings(byte[] leftSlab, int leftSlot, byte[] leftChunk, int leftOffset, byte[] rightSlab, int rightSlot, byte[] rightChunk, int rightOffset)
    {
        int leftLength = stringLength(leftSlab, leftSlot);
        byte[] leftBytes = leftChunk;
        int leftStart = leftOffset;
        if (leftLength <= SHORT_STRING_MAX_LENGTH) {
            leftBytes = leftSlab;
            leftStart = leftSlot + 1;
        }
        int rightLength = stringLength(rightSlab, rightSlot);
        byte[] rightBytes = rightChunk;
        int rightStart = rightOffset;
        if (rightLength <= SHORT_STRING_MAX_LENGTH) {
            rightBytes = rightSlab;
            rightStart = rightSlot + 1;
        }
        return Arrays.compareUnsigned(leftBytes, leftStart, leftStart + leftLength, rightBytes, rightStart, rightStart + rightLength);
    }

    /**
     * Copies {@code length > 0} bytes of the string in the slot at {@code slot}, whose bytes, unless it is short, are at
     * {@code cursor} of {@code chunk}, to {@code output} at {@code outputOffset}, and returns the cursor after them.
     */
    @UsedByGeneratedCode
    static int copyString(byte[] slab, int slot, int length, byte[] chunk, int cursor, byte[] output, int outputOffset)
    {
        if (length <= SHORT_STRING_MAX_LENGTH) {
            System.arraycopy(slab, slot + 1, output, outputOffset, length);
            return cursor;
        }
        System.arraycopy(chunk, cursor, output, outputOffset, length);
        return cursor + length;
    }

    /**
     * Returns {@code bytes}, or a copy with room for at least {@code size} bytes.
     */
    @UsedByGeneratedCode
    static byte[] ensureByteCapacity(byte[] bytes, int size)
    {
        if (size <= bytes.length) {
            return bytes;
        }
        return Arrays.copyOf(bytes, grownLength(bytes.length, size));
    }

    // packed values

    /**
     * Writes the count and null flag of a packed slot.
     */
    @UsedByGeneratedCode
    static void setPackedHeader(byte[] slab, int slot, int length, boolean hasNull)
    {
        int header = length;
        if (hasNull) {
            header |= HAS_NULLS;
        }
        INT_HANDLE.set(slab, slot, header);
    }

    /**
     * Whether the value in the packed slot at {@code slot} has a null element, field or map value.
     */
    @UsedByGeneratedCode
    static boolean packedHasNull(byte[] slab, int slot)
    {
        return ((int) INT_HANDLE.get(slab, slot) & HAS_NULLS) != 0;
    }

    /**
     * The element or entry count of the value in the packed slot at {@code slot}.
     */
    @UsedByGeneratedCode
    static int packedLength(byte[] slab, int slot)
    {
        return (int) INT_HANDLE.get(slab, slot) & ~HAS_NULLS;
    }

    /**
     * Returns {@code values}, or a copy with room for at least {@code size} values.
     */
    @UsedByGeneratedCode
    static short[] ensureShortCapacity(short[] values, int size)
    {
        if (size <= values.length) {
            return values;
        }
        return Arrays.copyOf(values, grownLength(values.length, size));
    }

    /**
     * Returns {@code values}, or a copy with room for at least {@code size} values.
     */
    @UsedByGeneratedCode
    static long[] ensureLongCapacity(long[] values, int size)
    {
        if (size <= values.length) {
            return values;
        }
        return Arrays.copyOf(values, grownLength(values.length, size));
    }

    /**
     * Returns {@code values}, or a copy with room for at least {@code size} values.
     */
    @UsedByGeneratedCode
    static int[] ensureIntCapacity(int[] values, int size)
    {
        if (size <= values.length) {
            return values;
        }
        return Arrays.copyOf(values, grownLength(values.length, size));
    }

    /**
     * Returns the validity bitmap {@code valid}, or a copy with room for at least {@code size} bits, every new one set.
     */
    @UsedByGeneratedCode
    static long[] ensureValidCapacity(long[] valid, int size)
    {
        int words = Bitmap.wordsForBits(size);
        if (words <= valid.length) {
            return valid;
        }
        long[] grown = Arrays.copyOf(valid, grownLength(valid.length, words));
        Arrays.fill(grown, valid.length, grown.length, -1L);
        return grown;
    }

    /**
     * A validity bitmap with room for at least {@code size} bits, every bit set, including the unused bits of the last
     * word: gather clears only the bits of null values, so a bit it fills later must already read as valid.
     */
    private static long[] newValidWords(int size)
    {
        long[] valid = new long[Bitmap.wordsForBits(size)];
        Arrays.fill(valid, -1L);
        return valid;
    }

    private static int grownLength(int length, int size)
    {
        return (int) max(size, min(Integer.MAX_VALUE - 8, 2L * length));
    }
}
