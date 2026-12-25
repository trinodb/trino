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
package io.trino.parquet.writer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.ColumnarMap;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation.ListLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.MapLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.VariantLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.isShredded;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.shredVariantType;
import static io.trino.parquet.writer.VariantSchemaInferrer.MAX_SAMPLE_ROWS;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// Chooses the shredding schemas for the variants in a file from the first pages of the file, and keeps these pages until
/// then. A variant can be a column, or be nested in a row, an array, or a map.
final class VariantSchemaSelector
{
    @VisibleForTesting
    static final long MAX_SAMPLE_BYTES = DataSize.of(4, MEGABYTE).toBytes();

    private final VariantShreddingMode mode;
    private final long maxSampleBytes;
    private MessageType messageType;
    private final List<Page> pages = new ArrayList<>();
    private long rowCount;
    private long sizeInBytes;
    private long retainedSizeInBytes;

    private VariantSchemaSelector(MessageType messageType, VariantShreddingMode mode, long maxSampleBytes)
    {
        this.messageType = requireNonNull(messageType, "messageType is null");
        this.mode = requireNonNull(mode, "mode is null");
        this.maxSampleBytes = maxSampleBytes;
    }

    /// Returns empty if the schema of the file does not depend on its pages.
    public static Optional<VariantSchemaSelector> create(MessageType messageType, VariantShreddingMode mode, long maxSampleBytes)
    {
        if (mode == VariantShreddingMode.DISABLED || !hasUnshreddedVariant(messageType)) {
            return Optional.empty();
        }
        return Optional.of(new VariantSchemaSelector(messageType, mode, min(maxSampleBytes, MAX_SAMPLE_BYTES)));
    }

    public void addPage(Page page)
    {
        pages.add(page);
        rowCount += page.getPositionCount();
        sizeInBytes += page.getSizeInBytes();
        retainedSizeInBytes += page.getRetainedSizeInBytes();
        if (mode == VariantShreddingMode.PRESERVE) {
            messageType = selectSchemas(messageType, ImmutableList.of(page), blocks -> findSchema(getOnlyElement(blocks)));
        }
    }

    /// Returns whether the schema can be selected, because it is known or because the sample is large enough.
    public boolean isReady()
    {
        // Small pages can retain large blocks
        return !hasUnshreddedVariant(messageType) || rowCount >= MAX_SAMPLE_ROWS || max(sizeInBytes, retainedSizeInBytes) >= maxSampleBytes;
    }

    /// Returns the type of the file, where every variant with a schema is shredded.
    public MessageType selectSchema()
    {
        return switch (mode) {
            case DISABLED, PRESERVE -> messageType;
            case AUTO -> selectSchemas(messageType, pages, VariantSchemaInferrer::inferSchema);
        };
    }

    public List<Page> getPages()
    {
        return pages;
    }

    public long getSizeInBytes()
    {
        return sizeInBytes;
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    private static MessageType selectSchemas(MessageType messageType, List<Page> pages, Function<List<Block>, Optional<VariantShreddingSchema>> selectSchema)
    {
        ImmutableList.Builder<Type> fields = ImmutableList.builder();
        for (int i = 0; i < messageType.getFieldCount(); i++) {
            int channel = i;
            fields.add(shredVariants(messageType.getType(channel), pages.stream()
                    .map(page -> page.getBlock(channel))
                    .collect(toImmutableList()), selectSchema));
        }
        return new MessageType(messageType.getName(), fields.build());
    }

    private static Type shredVariants(Type type, List<Block> blocks, Function<List<Block>, Optional<VariantShreddingSchema>> selectSchema)
    {
        if (!hasUnshreddedVariant(type)) {
            return type;
        }
        GroupType group = type.asGroupType();
        return switch (group.getLogicalTypeAnnotation()) {
            case VariantLogicalTypeAnnotation _ -> selectSchema.apply(blocks)
                    .map(schema -> shredVariantType(group, schema))
                    .orElse(group);
            case ListLogicalTypeAnnotation _ -> {
                GroupType list = group.getType(0).asGroupType();
                List<Block> elements = blocks.stream()
                        .map(block -> ColumnarArray.toColumnarArray(block).getElementsBlock())
                        .collect(toImmutableList());
                yield group.withNewFields(list.withNewFields(shredVariants(list.getType(0), elements, selectSchema)));
            }
            case MapLogicalTypeAnnotation _ -> {
                GroupType keyValue = group.getType(0).asGroupType();
                List<ColumnarMap> maps = blocks.stream()
                        .map(ColumnarMap::toColumnarMap)
                        .collect(toImmutableList());
                yield group.withNewFields(keyValue.withNewFields(
                        shredVariants(keyValue.getType(0), maps.stream().map(ColumnarMap::getKeysBlock).collect(toImmutableList()), selectSchema),
                        shredVariants(keyValue.getType(1), maps.stream().map(ColumnarMap::getValuesBlock).collect(toImmutableList()), selectSchema)));
            }
            case null, default -> {
                // The writer skips null rows, so they must not use up the sample
                List<List<Block>> fieldBlocks = blocks.stream()
                        .map(RowBlock::getNullSuppressedRowFieldsFromBlock)
                        .collect(toImmutableList());
                ImmutableList.Builder<Type> fields = ImmutableList.builder();
                for (int i = 0; i < group.getFieldCount(); i++) {
                    int fieldIndex = i;
                    fields.add(shredVariants(group.getType(fieldIndex), fieldBlocks.stream()
                            .map(block -> block.get(fieldIndex))
                            .collect(toImmutableList()), selectSchema));
                }
                yield group.withNewFields(fields.build());
            }
        };
    }

    private static boolean hasUnshreddedVariant(MessageType messageType)
    {
        return messageType.getFields().stream().anyMatch(VariantSchemaSelector::hasUnshreddedVariant);
    }

    private static boolean hasUnshreddedVariant(Type type)
    {
        if (type.isPrimitive()) {
            return false;
        }
        GroupType group = type.asGroupType();
        if (group.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation) {
            return !isShredded(group);
        }
        return group.getFields().stream().anyMatch(VariantSchemaSelector::hasUnshreddedVariant);
    }

    private static Optional<VariantShreddingSchema> findSchema(Block block)
    {
        VariantBlock variants = (VariantBlock) block.getUnderlyingValueBlock();
        return variants.isShredded() ? Optional.of(variants.getShreddingSchema()) : Optional.empty();
    }
}
