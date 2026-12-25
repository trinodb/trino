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

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.util.Objects.requireNonNull;

/// Writes variants with a fixed shredding schema, following the
/// [Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).
///
/// A variant is turned into a row with one field for each of its columns, which the writers for rows, arrays, and
/// primitives can write. The columns of a block that is already shredded with the schema are used as they are. All other
/// variants are shredded row by row.
final class ShreddedVariantColumnWriter
        implements ColumnWriter
{
    private static final int INSTANCE_SIZE = instanceSize(ShreddedVariantColumnWriter.class);

    private final StructColumnWriter columnWriter;
    private final VariantShreddingSchema schema;
    private final ShreddedVariantMetadataCompleter metadataCompleter = new ShreddedVariantMetadataCompleter();

    /// @param columnWriter the writer for the metadata column followed by the columns of the root value
    ShreddedVariantColumnWriter(StructColumnWriter columnWriter, VariantShreddingSchema schema)
    {
        this.columnWriter = requireNonNull(columnWriter, "columnWriter is null");
        this.schema = requireNonNull(schema, "schema is null");
    }

    @Override
    public void writeBlock(ColumnChunk columnChunk)
            throws IOException
    {
        columnWriter.writeBlock(new ColumnChunk(
                toColumns(columnChunk.getBlock()),
                columnChunk.getRowCount(),
                columnChunk.getDefLevelWriterProviders(),
                columnChunk.getRepLevelWriterProviders()));
    }

    /// Returns a row for each variant, with the metadata followed by the columns of the root value.
    Block toColumns(Block block)
    {
        return switch (block) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> RunLengthEncodedBlock.create(toColumns((VariantBlock) runLengthEncodedBlock.getValue()), block.getPositionCount());
            case DictionaryBlock dictionaryBlock -> {
                VariantBlock dictionary = (VariantBlock) dictionaryBlock.getDictionary();
                if (!hasColumns(dictionary, schema) && dictionary.getPositionCount() > block.getPositionCount()) {
                    // Shred only the rows that are written
                    yield toColumns(dictionary.copyPositions(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), block.getPositionCount()));
                }
                yield dictionaryBlock.createProjection(toColumns(dictionary));
            }
            case VariantBlock variantBlock -> toColumns(variantBlock);
            default -> throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
        };
    }

    private RowBlock toColumns(VariantBlock block)
    {
        long[] variantIsPresent = variantIsPresent(block);
        ImmutableList.Builder<Block> columns = ImmutableList.builder();
        if (hasColumns(block, schema)) {
            columns.add(removeNullVariants(metadataCompleter.completeMetadata(block), variantIsPresent));
            addColumns(columns, block.getShreddedRoot(), variantIsPresent);
        }
        else {
            columns.addAll(VariantShredder.shred(block, schema));
        }
        return toRowBlock(block.getPositionCount(), variantIsPresent, columns.build());
    }

    @Nullable
    static long[] variantIsPresent(VariantBlock block)
    {
        if (!block.hasNull()) {
            return null;
        }
        long[] variantIsPresent = new long[wordsForBits(block.getPositionCount())];
        copyBits(block.getRawValueIsValid(), block.getRawOffset(), variantIsPresent, 0, block.getPositionCount());
        return variantIsPresent;
    }

    /// The metadata of a null variant is not defined, but the field of a null row must be null.
    static Block removeNullVariants(Block metadata, @Nullable long[] variantIsPresent)
    {
        if (variantIsPresent == null) {
            return metadata;
        }
        int nullPosition = metadata.getPositionCount();
        int[] positions = new int[metadata.getPositionCount()];
        boolean hasMetadataOfNull = false;
        for (int position = 0; position < positions.length; position++) {
            if (isSet(variantIsPresent, 0, position)) {
                positions[position] = position;
            }
            else {
                positions[position] = nullPosition;
                hasMetadataOfNull |= !metadata.isNull(position);
            }
        }
        if (!hasMetadataOfNull) {
            return metadata;
        }
        return DictionaryBlock.create(positions.length, metadata.copyWithAppendedNull(), positions);
    }

    /// Returns whether the block is shredded into the columns of the schema. The untyped column can be missing in the block,
    /// because it is only needed for values that do not fit the typed column.
    private static boolean hasColumns(VariantBlock block, VariantShreddingSchema schema)
    {
        return block.isShredded() && hasSameColumns(block.getShreddingSchema(), schema);
    }

    private static boolean hasSameColumns(VariantShreddingSchema left, VariantShreddingSchema right)
    {
        if (left == right) {
            return true;
        }
        return switch (left) {
            case UntypedSchema _ -> right instanceof UntypedSchema;
            case PrimitiveSchema(Type leftType, _) -> right instanceof PrimitiveSchema(Type rightType, _) && leftType.equals(rightType);
            case ArraySchema(VariantShreddingSchema leftElement, _) -> right instanceof ArraySchema(VariantShreddingSchema rightElement, _) && hasSameColumns(leftElement, rightElement);
            case ObjectSchema leftObject -> {
                if (!(right instanceof ObjectSchema rightObject) || leftObject.fields().size() != rightObject.fields().size()) {
                    yield false;
                }
                for (int i = 0; i < leftObject.fields().size(); i++) {
                    ObjectSchema.Field leftField = leftObject.fields().get(i);
                    ObjectSchema.Field rightField = rightObject.fields().get(i);
                    if (!leftField.name().equals(rightField.name()) || !hasSameColumns(leftField.schema(), rightField.schema())) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    /// Adds the untyped column of the node, followed by the typed column unless the node has none.
    ///
    /// @param parentIsPresent the positions where the parent has a typed value, or null if it has one at every position
    private static void addColumns(ImmutableList.Builder<Block> columns, ShreddedVariantNode node, @Nullable long[] parentIsPresent)
    {
        int positionCount = node.getPositionCount();
        Block untypedValues = node.getUntypedValues();
        if (untypedValues == null) {
            untypedValues = RunLengthEncodedBlock.create(VARBINARY.createNullBlock(), positionCount);
        }
        columns.add(untypedValues);

        switch (node) {
            case UntypedNode _ -> {}
            case PrimitiveNode primitiveNode -> columns.add(primitiveNode.getTypedValues());
            case ObjectNode objectNode -> {
                long[] objectIsPresent = objectNode.getRawObjectIsPresent() == null ? parentIsPresent : objectNode.getRawObjectIsPresent();
                ImmutableList.Builder<Block> fields = ImmutableList.builder();
                for (int i = 0; i < objectNode.getFieldCount(); i++) {
                    addColumns(fields, objectNode.getFieldNode(i), objectIsPresent);
                }
                columns.add(toRowBlock(positionCount, objectIsPresent, fields.build()));
            }
            case ArrayNode arrayNode -> {
                long[] arrayIsPresent = arrayNode.getRawArrayIsPresent() == null ? parentIsPresent : arrayNode.getRawArrayIsPresent();
                ImmutableList.Builder<Block> element = ImmutableList.builder();
                addColumns(element, arrayNode.getElementNode(), null);
                columns.add(ArrayBlock.fromElementBlock(
                        positionCount,
                        toValidity(positionCount, arrayIsPresent),
                        arrayNode.getRawOffsets(),
                        toRowBlock(arrayNode.getElementNode().getPositionCount(), null, element.build())));
            }
        }
    }

    static RowBlock toRowBlock(int positionCount, @Nullable long[] rowIsPresent, List<Block> columns)
    {
        return RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, toValidity(positionCount, rowIsPresent), columns.toArray(Block[]::new));
    }

    /// Returns the validity for a block, which is empty when there are no nulls, because such a block is much faster to write.
    static Optional<long[]> toValidity(int positionCount, @Nullable long[] isPresent)
    {
        return Optional.ofNullable(isPresent).filter(bitmap -> hasUnsetBit(bitmap, 0, positionCount));
    }

    @Override
    public void close()
    {
        columnWriter.close();
    }

    @Override
    public List<BufferData> getBuffer()
            throws IOException
    {
        return columnWriter.getBuffer();
    }

    @Override
    public long getEstimatedBufferedBytes(CompressionStats compressionStats)
    {
        return columnWriter.getEstimatedBufferedBytes(compressionStats);
    }

    @Override
    public CompressionStats getCompressionStats()
    {
        return columnWriter.getCompressionStats();
    }

    @Override
    public long getRetainedBytes()
    {
        return INSTANCE_SIZE + columnWriter.getRetainedBytes();
    }
}
