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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.variant.VariantPaths.FieldUse;
import io.trino.sql.gen.variant.VariantPaths.ShreddedField;
import io.trino.sql.gen.variant.VariantPaths.VariantPath;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.orPackedBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

/// Reads the paths of an expression from the shredded columns of each page, for one driver.
///
/// @param <T> the compiled form of the expression
@NotThreadSafe
public final class ShreddedVariantReader<T>
{
    private final ShreddedVariantPlans<T> plans;
    private final List<VariantPath> paths;
    private final int[] variantChannels;

    // The schemas of the last page, and what they resolved to. Pages of a file share the schema instance.
    private final VariantShreddingSchema[] schemas;
    private List<Optional<ShreddedField>> fields;
    private List<Optional<Type>> types;
    @Nullable
    private T plan;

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
        for (int channel : variantChannels) {
            Block block = page.getBlock(channel);
            VariantBlock variantBlock = (VariantBlock) block.getUnderlyingValueBlock();
            if (!variantBlock.isShredded()) {
                continue;
            }
            SelectedPositions variantPositions = getUnderlyingPositions(block, selectedPositions);
            for (int index = 0; index < fieldBlocks.length; index++) {
                Optional<ShreddedField> field = fields.get(index);
                if (paths.get(index).channel() == channel && field.isPresent()) {
                    fieldBlocks[index] = wrapLike(block, readField(variantBlock, field.orElseThrow(), paths.get(index).use(), variantPositions, unshredded));
                }
            }
        }
        ShreddedFieldsSourcePage shreddedPage = new ShreddedFieldsSourcePage(page, plans.paths().inputChannels().size(), fieldBlocks);
        return Optional.of(new ShreddedInput<>(plan, shreddedPage, selectedPositions, unshredded, countSetBits(unshredded)));
    }

    private static int countSetBits(long[] bitmap)
    {
        int count = 0;
        for (long word : bitmap) {
            count += Long.bitCount(word);
        }
        return count;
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
        if (!changed) {
            return;
        }

        fields = paths.stream()
                .map(path -> path.resolve(getSchema(path.channel())))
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
            plan = plans.createPlan(newTypes).orElse(null);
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
    private static Block readField(VariantBlock block, ShreddedField field, FieldUse use, SelectedPositions positions, long[] unshredded)
    {
        ShreddedVariantNode node = block.getShreddedRoot();
        List<Integer> fieldIndexes = field.fieldIndexes();
        for (int depth = 0; depth < fieldIndexes.size(); depth++) {
            ObjectNode objectNode = (ObjectNode) node;
            markMissingObjects(block, objectNode, positions, unshredded);
            node = objectNode.getFieldNode(fieldIndexes.get(depth));
            // The validity of the field is part of a typed column, so it is not needed for the last step to a typed column
            if (field.type() == VARIANT || depth < fieldIndexes.size() - 1) {
                block = block.getShreddedObjectFieldBlock(fieldIndexes.get(depth));
            }
        }
        if (field.type() == VARIANT) {
            return block;
        }
        PrimitiveNode primitiveNode = (PrimitiveNode) node;
        markUntypedValues(primitiveNode, use.variantNullIsNull(), positions, unshredded);
        return primitiveNode.getTypedValues();
    }

    /// Marks the positions that have a value, but not a shredded object. Reading a field of these fails, unless the object is
    /// only stored in binary form. The field of a missing value is missing, which the shredded column already says.
    private static void markMissingObjects(VariantBlock block, ObjectNode node, SelectedPositions positions, long[] unshredded)
    {
        long[] objectIsPresent = node.getRawObjectIsPresent();
        if (objectIsPresent == null) {
            return;
        }
        long[] valueIsValid = block.getRawValueIsValid();
        int offset = block.getRawOffset();
        if (positions.isList()) {
            for (int index = 0; index < positions.size(); index++) {
                int position = positions.position(index);
                if (!Bitmap.isSet(objectIsPresent, 0, position) && !block.isNull(position)) {
                    Bitmap.set(unshredded, 0, index);
                }
            }
            return;
        }
        for (int index = 0; index < positions.size(); index += Long.SIZE) {
            int count = Math.min(Long.SIZE, positions.size() - index);
            int position = positions.getOffset() + index;
            long missing = ~getBits(objectIsPresent, 0, position, count);
            if (valueIsValid != null) {
                missing &= getBits(valueIsValid, offset, position, count);
            }
            orPackedBits(unshredded, 0, index, missing, count);
        }
    }

    /// Marks the positions with a value that did not fit the typed column. A Variant null is only marked if it must be
    /// distinguished from the null that the typed column holds.
    private static void markUntypedValues(PrimitiveNode node, boolean variantNullIsNull, SelectedPositions positions, long[] unshredded)
    {
        Block untypedValues = node.getUntypedValues();
        if (untypedValues == null) {
            return;
        }
        for (int index = 0; index < positions.size(); index++) {
            int position = positions.position(index);
            if (!untypedValues.isNull(position) && !(variantNullIsNull && VARBINARY.getSlice(untypedValues, position).equals(Variant.NULL_VALUE.data()))) {
                Bitmap.set(unshredded, 0, index);
            }
        }
    }

    /// @param plan the compiled form of the rewritten expression
    /// @param page the input channels of the original expression, followed by the shredded columns. Both expressions must be
    ///         evaluated on this page, because it records whether a column failed to load.
    /// @param unshredded the indexes in the selected positions where the original expression must be evaluated instead, using
    ///         the [Bitmap] encoding
    /// @param unshreddedCount the number of these indexes
    public record ShreddedInput<T>(T plan, ShreddedFieldsSourcePage page, SelectedPositions selectedPositions, long[] unshredded, int unshreddedCount)
    {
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
                if (Bitmap.isSet(unshredded, 0, index)) {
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
    }

    /// @param shredded the positions for the compiled form of the rewritten expression
    /// @param unshredded the positions for the original expression
    public record SplitPositions(SelectedPositions shredded, SelectedPositions unshredded) {}

    /// Adds the shredded columns to a page, without loading the other columns.
    public static final class ShreddedFieldsSourcePage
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
