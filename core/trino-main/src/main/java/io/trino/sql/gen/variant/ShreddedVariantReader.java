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
package io.trino.sql.gen.variant;

import com.google.common.collect.ImmutableList;
import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.sql.gen.variant.VariantPaths.FieldUse;
import io.trino.sql.gen.variant.VariantPaths.FieldUse.CastTo;
import io.trino.sql.gen.variant.VariantPaths.ShreddedField;
import io.trino.sql.gen.variant.VariantPaths.VariantPath;
import jakarta.annotation.Nullable;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.orPackedBits;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.primitiveHeader;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isNarrowingIntegerCast;
import static java.util.Objects.requireNonNull;

/// Reads the paths of an expression from the shredded columns of each page, for one driver.
///
/// @param <T> the compiled form of the expression
@NotThreadSafe
public final class ShreddedVariantReader<T>
{
    private static final byte VARIANT_NULL_HEADER = primitiveHeader(PrimitiveType.NULL);
    // A value is uncovered if a narrowing cast can not read it from the column, because it is not in the column or does not fit
    // the type of the cast. The original expression evaluates these rows. It reads every field from the variant, which costs more
    // than only reading the fields of the narrowing casts as variants.
    private static final int MIN_ROWS_PER_UNCOVERED_VALUE = 8;
    // The first batches of a driver only have a few rows, where a single value would decide
    private static final int MIN_ROWS_PER_DECISION = 1024;
    // Pages of files with different column types can alternate. The limit is low, because a compiled form can hold on to its last
    // dictionary, and that memory is not counted anywhere.
    private static final int MAX_RECENT_PLANS = 4;

    private final ShreddedVariantPlans<T> plans;
    private final List<VariantPath> paths;
    private final int[] variantChannels;

    // The schemas of the last page, and what they resolved to. Pages of a file share the schema instance.
    private final VariantShreddingSchema[] schemas;
    private List<Optional<ShreddedField>> fields;
    private List<Optional<Type>> types;
    @Nullable
    private T plan;
    // Whether casts to a narrower integer type use the shredded column. This ends when many of their values are uncovered. The
    // expression normally does not cast these, for example because another field tells what the value means.
    private boolean readNarrowingCasts = true;
    // The rows that narrowing casts read from columns since the last decision, and the uncovered values in them. Every decision
    // starts over, so that the files before do not hide a file with many uncovered values.
    private long narrowingCastRows;
    private long uncoveredValues;
    // The last plans by the types they were created for, which keep their state while pages of other types are read. The first one
    // was not used for the longest time.
    private final Map<List<Optional<Type>>, T> recentPlans = new LinkedHashMap<>(MAX_RECENT_PLANS, 0.75f, true)
    {
        @Override
        protected boolean removeEldestEntry(Map.Entry<List<Optional<Type>>, T> eldest)
        {
            return size() > MAX_RECENT_PLANS;
        }
    };

    public ShreddedVariantReader(ShreddedVariantPlans<T> plans)
    {
        this.plans = requireNonNull(plans, "plans is null");
        this.paths = plans.paths().paths();
        this.variantChannels = paths.stream()
                .mapToInt(VariantPath::channel)
                .distinct()
                .toArray();
        this.schemas = new VariantShreddingSchema[variantChannels.length];
        this.fields = ImmutableList.of();
        this.types = ImmutableList.of();
    }

    /// Returns the input for the compiled form of the expression, or empty if the page must be evaluated by the original
    /// expression, because no path can be read from a shredded column or the rewritten expression can not be compiled.
    ///
    /// @param page the input channels of the original expression
    public Optional<ShreddedInput<T>> read(SourcePage page, SelectedPositions selectedPositions)
    {
        updatePlan(page);
        if (plan == null) {
            return Optional.empty();
        }

        long[] unshredded = new long[wordsForBits(selectedPositions.size())];
        Block[] fieldBlocks = new Block[paths.size()];
        boolean readsNarrowingCast = false;
        for (int channel : variantChannels) {
            Block block = page.getBlock(channel);
            VariantBlock variantBlock = (VariantBlock) block.getUnderlyingValueBlock();
            if (!variantBlock.isShredded()) {
                continue;
            }
            boolean isRun = block instanceof RunLengthEncodedBlock;
            SelectedPositions variantPositions = isRun ? positionsRange(0, 1) : getUnderlyingPositions(block, selectedPositions);
            long[] variantUnshredded = isRun ? new long[1] : unshredded;
            for (int index = 0; index < fieldBlocks.length; index++) {
                Optional<ShreddedField> field = fields.get(index);
                if (paths.get(index).channel() == channel && field.isPresent()) {
                    FieldUse use = paths.get(index).use();
                    Type type = field.orElseThrow().type();
                    FieldColumn column = readField(variantBlock, field.orElseThrow(), use, variantPositions, variantUnshredded);
                    if (use instanceof CastTo(Type targetType) && isNarrowingIntegerCast(type, targetType)) {
                        int count = column.untypedCount() + markOutOfRangeValues(column.values(), type, targetType, variantPositions, variantUnshredded);
                        uncoveredValues += isRun ? (long) count * selectedPositions.size() : count;
                        readsNarrowingCast = true;
                    }
                    fieldBlocks[index] = wrapLike(block, column.values());
                }
            }
            if (isRun && Bitmap.isSet(variantUnshredded, 0, 0)) {
                setBits(unshredded, 0, 0, selectedPositions.size());
            }
        }
        if (readsNarrowingCast && hasManyUncoveredValues(selectedPositions.size())) {
            // This happens only once, because the narrowing casts do not use the columns after it
            readNarrowingCasts = false;
            // The plans that read these columns are not used again, but can hold on to a dictionary
            recentPlans.clear();
            resolvePaths();
            return read(page, selectedPositions);
        }
        ShreddedFieldsSourcePage shreddedPage = new ShreddedFieldsSourcePage(page, plans.paths().inputChannels().size(), fieldBlocks);
        return Optional.of(new ShreddedInput<>(plan, shreddedPage, selectedPositions, unshredded));
    }

    /// Adds rows that a narrowing cast read from a column, and returns whether enough rows were read to find that many of their
    /// values are uncovered.
    private boolean hasManyUncoveredValues(int rows)
    {
        narrowingCastRows += rows;
        if (narrowingCastRows < MIN_ROWS_PER_DECISION) {
            return false;
        }
        boolean many = uncoveredValues * MIN_ROWS_PER_UNCOVERED_VALUE > narrowingCastRows;
        narrowingCastRows = 0;
        uncoveredValues = 0;
        return many;
    }

    private void updatePlan(SourcePage page)
    {
        boolean changed = false;
        for (int i = 0; i < variantChannels.length; i++) {
            VariantShreddingSchema schema = ((VariantBlock) page.getBlock(variantChannels[i]).getUnderlyingValueBlock()).getShreddingSchema();
            if (schema != schemas[i]) {
                // Pages read from an exchange have their own instance of the schema
                changed |= !Objects.equals(schema, schemas[i]);
                schemas[i] = schema;
            }
        }
        if (changed) {
            resolvePaths();
        }
    }

    private void resolvePaths()
    {
        fields = paths.stream()
                .map(path -> path.resolve(getSchema(path.channel()), readNarrowingCasts))
                .collect(toImmutableList());
        List<Optional<Type>> newTypes = fields.stream()
                .map(field -> field.map(ShreddedField::type))
                .collect(toImmutableList());
        if (newTypes.equals(types)) {
            return;
        }
        // The caller may continue after a failure to create the plan
        plan = null;
        types = ImmutableList.of();
        if (newTypes.stream().anyMatch(Optional::isPresent)) {
            // Nothing is kept for types that can not be compiled. The shared plans remember them.
            plan = recentPlans.computeIfAbsent(newTypes, key -> plans.createPlan(key).orElse(null));
        }
        types = newTypes;
    }

    @Nullable
    private VariantShreddingSchema getSchema(int channel)
    {
        for (int i = 0; i < variantChannels.length; i++) {
            if (variantChannels[i] == channel) {
                return schemas[i];
            }
        }
        throw new IllegalArgumentException("Not a channel of a path: " + channel);
    }

    private static SelectedPositions getUnderlyingPositions(Block block, SelectedPositions selectedPositions)
    {
        if (block instanceof VariantBlock) {
            return selectedPositions;
        }
        int[] positions = new int[selectedPositions.size()];
        for (int index = 0; index < positions.length; index++) {
            positions[index] = block.getUnderlyingValuePosition(selectedPositions.position(index));
        }
        return positionsList(positions, 0, positions.length);
    }

    private static Block wrapLike(Block block, Block field)
    {
        return switch (block) {
            case VariantBlock _ -> field;
            case DictionaryBlock dictionaryBlock -> dictionaryBlock.createProjection(field);
            case RunLengthEncodedBlock runLengthEncodedBlock -> RunLengthEncodedBlock.create(field, runLengthEncodedBlock.getPositionCount());
            default -> throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
        };
    }

    /// Returns the column of the field, and marks the selected positions that it does not cover.
    private static FieldColumn readField(VariantBlock block, ShreddedField field, FieldUse use, SelectedPositions positions, long[] unshredded)
    {
        ShreddedVariantNode node = block.getShreddedRoot();
        List<Integer> fieldIndexes = field.fieldIndexes();
        for (int depth = 0; depth < fieldIndexes.size(); depth++) {
            ObjectNode objectNode = (ObjectNode) node;
            if (depth == 0) {
                markNonShreddedObjects(objectNode, block.getRawValueIsValid(), positions, unshredded);
            }
            else {
                markUntypedObjects(objectNode, positions, unshredded);
            }
            int fieldIndex = fieldIndexes.get(depth);
            node = objectNode.getFieldNode(fieldIndex);
            if (field.type() == VARIANT) {
                // The nulls of the field depend on the objects above it. They are part of a typed column, which is null where one of
                // the objects is missing.
                block = block.getShreddedObjectFieldBlock(fieldIndex);
            }
        }
        if (field.type() == VARIANT) {
            return new FieldColumn(block, 0);
        }
        PrimitiveNode primitiveNode = (PrimitiveNode) node;
        int untypedCount = markUntypedValues(primitiveNode, use.variantNullIsNull(), positions, unshredded);
        return new FieldColumn(primitiveNode.getTypedValues(), untypedCount);
    }

    /// Marks the positions where the variant is not SQL null, but is not a shredded object. Reading a field of these fails, unless
    /// the object is only stored in binary form. The variant is Variant null if it has neither an object nor an untyped value.
    ///
    /// @param valueIsValid the positions that are not SQL null, using the [Bitmap] encoding, or null if no position is SQL null
    private static void markNonShreddedObjects(ObjectNode root, @Nullable long[] valueIsValid, SelectedPositions positions, long[] unshredded)
    {
        long[] objectIsPresent = root.getRawObjectIsPresent();
        if (objectIsPresent == null) {
            return;
        }
        for (int index = 0; index < positions.size(); index += Long.SIZE) {
            int count = Math.min(Long.SIZE, positions.size() - index);
            long nonShredded = ~getSelectedBits(objectIsPresent, 0, positions, index, count);
            if (valueIsValid != null) {
                nonShredded &= getSelectedBits(valueIsValid, 0, positions, index, count);
            }
            orPackedBits(unshredded, 0, index, nonShredded, count);
        }
    }

    /// Marks the positions where a field has a value that is not a shredded object. Unlike for the variant itself, neither an
    /// object nor an untyped value means that the field is missing. Everything below it is then also missing, which the shredded
    /// column already says. An untyped value next to a shredded object only holds fields that do not have a column.
    private static void markUntypedObjects(ObjectNode node, SelectedPositions positions, long[] unshredded)
    {
        long[] objectIsPresent = node.getRawObjectIsPresent();
        Block untypedValues = node.getUntypedValues();
        if (objectIsPresent == null || untypedValues == null || isNullRun(untypedValues)) {
            return;
        }
        for (int index = 0; index < positions.size(); index += Long.SIZE) {
            int count = Math.min(Long.SIZE, positions.size() - index);
            long untyped = getNonNullBits(untypedValues, positions, index, count);
            if (untyped != 0) {
                orPackedBits(unshredded, 0, index, untyped & ~getSelectedBits(objectIsPresent, 0, positions, index, count), count);
            }
        }
    }

    /// Marks the positions with a value that did not fit the typed column, and returns their number. A Variant null is only marked
    /// if it must be distinguished from the null that the typed column holds.
    private static int markUntypedValues(PrimitiveNode node, boolean variantNullIsNull, SelectedPositions positions, long[] unshredded)
    {
        Block untypedValues = node.getUntypedValues();
        if (untypedValues == null || isNullRun(untypedValues)) {
            return 0;
        }
        VariableWidthBlock values = (VariableWidthBlock) untypedValues.getUnderlyingValueBlock();
        if (untypedValues instanceof RunLengthEncodedBlock) {
            if (!variantNullIsNull || !isVariantNull(values, 0)) {
                setBits(unshredded, 0, 0, positions.size());
                return positions.size();
            }
            return 0;
        }
        int untypedCount = 0;
        for (int index = 0; index < positions.size(); index += Long.SIZE) {
            int count = Math.min(Long.SIZE, positions.size() - index);
            long untyped = getNonNullBits(untypedValues, positions, index, count);
            long remaining = variantNullIsNull ? untyped : 0;
            while (remaining != 0) {
                int bit = Long.numberOfTrailingZeros(remaining);
                if (isVariantNull(values, untypedValues.getUnderlyingValuePosition(positions.position(index + bit)))) {
                    untyped &= ~(1L << bit);
                }
                remaining &= remaining - 1;
            }
            orPackedBits(unshredded, 0, index, untyped, count);
            untypedCount += Long.bitCount(untyped);
        }
        return untypedCount;
    }

    /// Marks the positions with an integer that does not fit the narrower integer type, and returns their number.
    private static int markOutOfRangeValues(Block typedValues, Type type, Type targetType, SelectedPositions positions, long[] unshredded)
    {
        int bitCount = ((FixedWidthType) targetType).getFixedSize() * Byte.SIZE;
        if (typedValues instanceof RunLengthEncodedBlock) {
            Block value = typedValues.getUnderlyingValueBlock();
            if (!value.isNull(0) && getBitsOutOfRange(type.getLong(value, 0), bitCount) != 0) {
                setBits(unshredded, 0, 0, positions.size());
                return positions.size();
            }
            return 0;
        }
        int outOfRangeCount = 0;
        for (int index = 0; index < positions.size(); index += Long.SIZE) {
            int count = Math.min(Long.SIZE, positions.size() - index);
            if (!mayHaveOutOfRangeValue(typedValues, bitCount, positions, index, count)) {
                continue;
            }
            // The values under a null are arbitrary
            long outOfRange = getNonNullBits(typedValues, positions, index, count);
            long remaining = outOfRange;
            while (remaining != 0) {
                int bit = Long.numberOfTrailingZeros(remaining);
                if (getBitsOutOfRange(type.getLong(typedValues, positions.position(index + bit)), bitCount) == 0) {
                    outOfRange &= ~(1L << bit);
                }
                remaining &= remaining - 1;
            }
            orPackedBits(unshredded, 0, index, outOfRange, count);
            outOfRangeCount += Long.bitCount(outOfRange);
        }
        return outOfRangeCount;
    }

    /// Returns false if none of up to 64 selected positions can have a value that does not fit. The loops do not have a branch for
    /// each value, because the values normally fit.
    private static boolean mayHaveOutOfRangeValue(Block typedValues, int bitCount, SelectedPositions positions, int index, int count)
    {
        long outOfRange = 0;
        switch (typedValues) {
            case LongArrayBlock block -> {
                long[] values = block.getRawValues();
                int offset = block.getRawValuesOffset();
                for (int i = 0; i < count; i++) {
                    outOfRange |= getBitsOutOfRange(values[offset + positions.position(index + i)], bitCount);
                }
            }
            case IntArrayBlock block -> {
                int[] values = block.getRawValues();
                int offset = block.getRawValuesOffset();
                for (int i = 0; i < count; i++) {
                    outOfRange |= getBitsOutOfRange(values[offset + positions.position(index + i)], bitCount);
                }
            }
            case ShortArrayBlock block -> {
                short[] values = block.getRawValues();
                int offset = block.getRawValuesOffset();
                for (int i = 0; i < count; i++) {
                    outOfRange |= getBitsOutOfRange(values[offset + positions.position(index + i)], bitCount);
                }
            }
            default -> {
                return true;
            }
        }
        return outOfRange != 0;
    }

    /// Returns zero exactly if the value fits a signed integer with the number of bits, which must be less than 64.
    private static long getBitsOutOfRange(long value, int bitCount)
    {
        return (value + (1L << (bitCount - 1))) >>> bitCount;
    }

    private static boolean isVariantNull(VariableWidthBlock values, int position)
    {
        return values.getSliceLength(position) == 1 && values.getRawSlice().getByte(values.getRawSliceOffset(position)) == VARIANT_NULL_HEADER;
    }

    private static boolean isNullRun(Block block)
    {
        return block instanceof RunLengthEncodedBlock && block.mayHaveNull();
    }

    /// Returns whether each of up to 64 selected positions is not null, with the position at the index in the low bit.
    private static long getNonNullBits(Block block, SelectedPositions positions, int index, int count)
    {
        if (block instanceof VariableWidthBlock valueBlock) {
            long[] valueIsValid = valueBlock.getRawValueIsValid();
            if (valueIsValid != null) {
                return getSelectedBits(valueIsValid, valueBlock.getRawArrayBase(), positions, index, count);
            }
        }
        else if (block.mayHaveNull()) {
            long bits = 0;
            for (int i = 0; i < count; i++) {
                if (!block.isNull(positions.position(index + i))) {
                    bits |= 1L << i;
                }
            }
            return bits;
        }
        return -1L >>> (Long.SIZE - count);
    }

    /// Returns the bits of up to 64 selected positions, with the position at the index in the low bit.
    private static long getSelectedBits(long[] rawWords, int rawBitOffset, SelectedPositions positions, int index, int count)
    {
        if (!positions.isList()) {
            return getBits(rawWords, rawBitOffset, positions.getOffset() + index, count);
        }
        long bits = 0;
        for (int i = 0; i < count; i++) {
            if (Bitmap.isSet(rawWords, rawBitOffset, positions.position(index + i))) {
                bits |= 1L << i;
            }
        }
        return bits;
    }

    /// @param untypedCount the number of selected positions with a value of the field that is not in the typed column. This does not
    ///         include the positions that are not covered because of an object above the field.
    private record FieldColumn(Block values, int untypedCount) {}

    /// The input of the compiled form for the selected positions of a page.
    public static final class ShreddedInput<T>
    {
        private final T plan;
        private final ShreddedFieldsSourcePage page;
        private final SelectedPositions selectedPositions;
        private final long[] unshreddedBitmap;
        private final int unshreddedCount;

        private ShreddedInput(T plan, ShreddedFieldsSourcePage page, SelectedPositions selectedPositions, long[] unshreddedBitmap)
        {
            this.plan = requireNonNull(plan, "plan is null");
            this.page = requireNonNull(page, "page is null");
            this.selectedPositions = requireNonNull(selectedPositions, "selectedPositions is null");
            this.unshreddedBitmap = requireNonNull(unshreddedBitmap, "unshreddedBitmap is null");
            this.unshreddedCount = countSetBits(unshreddedBitmap);
        }

        /// Returns the compiled form of the rewritten expression.
        public T plan()
        {
            return plan;
        }

        /// Returns the input channels of the original expression, followed by the shredded columns. Both expressions must be
        /// evaluated on this page, because it records whether a column failed to load.
        public SourcePage page()
        {
            return page;
        }

        public SelectedPositions selectedPositions()
        {
            return selectedPositions;
        }

        /// Returns the indexes in the selected positions where the original expression must be evaluated instead, using the
        /// [Bitmap] encoding. These rows have a value that is not in a shredded column, or that does not fit the integer type it is
        /// cast to.
        public long[] unshreddedBitmap()
        {
            return unshreddedBitmap;
        }

        /// Returns the number of indexes in [#unshreddedBitmap()].
        public int unshreddedCount()
        {
            return unshreddedCount;
        }

        /// Throws the failure to load a column of the page, if there was one.
        ///
        /// This must be called before evaluating the page again after a failure. A page source may continue with the data after
        /// the part that failed, so loading the column again can return the values of other rows.
        public void throwIfLoadFailed()
        {
            if (page.loadFailure != null) {
                throw page.loadFailure;
            }
        }

        /// Splits the selected positions by the expression that must be evaluated on them.
        public SplitPositions splitPositions()
        {
            int[] shreddedPositions = new int[selectedPositions.size() - unshreddedCount];
            int[] unshreddedPositions = new int[unshreddedCount];
            int shreddedIndex = 0;
            int unshreddedIndex = 0;
            for (int index = 0; index < selectedPositions.size(); index++) {
                if (Bitmap.isSet(unshreddedBitmap, 0, index)) {
                    unshreddedPositions[unshreddedIndex] = selectedPositions.position(index);
                    unshreddedIndex++;
                }
                else {
                    shreddedPositions[shreddedIndex] = selectedPositions.position(index);
                    shreddedIndex++;
                }
            }
            return new SplitPositions(positionsList(shreddedPositions, 0, shreddedPositions.length), positionsList(unshreddedPositions, 0, unshreddedPositions.length));
        }

        private static int countSetBits(long[] bitmap)
        {
            int count = 0;
            for (long word : bitmap) {
                count += Long.bitCount(word);
            }
            return count;
        }
    }

    /// @param shredded the positions for the compiled form of the rewritten expression
    /// @param unshredded the positions for the original expression
    public record SplitPositions(SelectedPositions shredded, SelectedPositions unshredded) {}

    /// Adds the shredded columns to a page, without loading the other columns.
    private static final class ShreddedFieldsSourcePage
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(ShreddedFieldsSourcePage.class);

        private final SourcePage sourcePage;
        private final int sourceChannelCount;
        private final Block[] fieldBlocks;
        @Nullable
        private RuntimeException loadFailure;

        private ShreddedFieldsSourcePage(SourcePage sourcePage, int sourceChannelCount, Block[] fieldBlocks)
        {
            this.sourcePage = requireNonNull(sourcePage, "sourcePage is null");
            this.sourceChannelCount = sourceChannelCount;
            this.fieldBlocks = requireNonNull(fieldBlocks, "fieldBlocks is null");
        }

        @Override
        public int getPositionCount()
        {
            return sourcePage.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return sourcePage.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            // The fields share the columns of the source page
            return INSTANCE_SIZE + sizeOf(fieldBlocks) + sourcePage.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(fieldBlocks, sizeOf(fieldBlocks));
            sourcePage.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return sourceChannelCount + fieldBlocks.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            if (channel < sourceChannelCount) {
                try {
                    return sourcePage.getBlock(channel);
                }
                catch (RuntimeException e) {
                    loadFailure = e;
                    throw e;
                }
            }
            return requireNonNull(fieldBlocks[channel - sourceChannelCount], "Path is not read from a shredded column");
        }

        @Override
        public Page getPage()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            throw new UnsupportedOperationException();
        }
    }
}
