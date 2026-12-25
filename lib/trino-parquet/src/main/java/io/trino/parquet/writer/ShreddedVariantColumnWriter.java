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
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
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
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.parquet.writer.VariantShredder.maskNullVariantMetadata;
import static io.trino.parquet.writer.VariantShredder.toRowBlock;
import static io.trino.parquet.writer.VariantShredder.toValidity;
import static io.trino.spi.block.Bitmap.copyBits;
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
    private final ShreddedVariantMetadataCompleter metadataCompleter;

    /// @param columnWriter the writer for the metadata column followed by the columns of the root value
    ShreddedVariantColumnWriter(StructColumnWriter columnWriter, VariantShreddingSchema schema)
    {
        this.columnWriter = requireNonNull(columnWriter, "columnWriter is null");
        this.schema = requireNonNull(schema, "schema is null");
        this.metadataCompleter = new ShreddedVariantMetadataCompleter(schema);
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
    @VisibleForTesting
    Block toColumns(Block block)
    {
        return switch (block) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> RunLengthEncodedBlock.create(toColumns((VariantBlock) runLengthEncodedBlock.getValue()), block.getPositionCount());
            case DictionaryBlock dictionaryBlock -> {
                VariantBlock dictionary = (VariantBlock) dictionaryBlock.getDictionary();
                // A page that is split over many writers has a few rows of a large dictionary for each of them, so convert only
                // the rows that are written
                if (hasColumns(dictionary, schema)) {
                    // Copying rows costs more than using the columns as they are, unless most rows are not written
                    if (dictionary.getPositionCount() <= 2L * block.getPositionCount()) {
                        yield dictionaryBlock.createProjection(toColumns(dictionary));
                    }
                    int[] positions = IntStream.range(0, block.getPositionCount()).toArray();
                    yield toColumns(dictionaryBlock.copyPositions(positions, 0, positions.length));
                }
                if (dictionary.getPositionCount() <= block.getPositionCount()) {
                    yield dictionaryBlock.createProjection(toColumns(dictionary));
                }
                yield shred(dictionaryBlock, variantIsPresent(dictionaryBlock));
            }
            case VariantBlock variantBlock -> toColumns(variantBlock);
            default -> throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
        };
    }

    private RowBlock toColumns(VariantBlock block)
    {
        long[] variantIsPresent = variantIsPresent(block);
        if (!hasColumns(block, schema)) {
            return shred(block, variantIsPresent);
        }
        ImmutableList.Builder<Block> columns = ImmutableList.builder();
        columns.add(maskNullVariantMetadata(metadataCompleter.completeMetadata(block), variantIsPresent));
        addColumns(columns, block.getShreddedRoot(), variantIsPresent);
        return toRowBlock(block.getPositionCount(), variantIsPresent, columns.build());
    }

    private RowBlock shred(Block block, @Nullable long[] variantIsPresent)
    {
        return toRowBlock(block.getPositionCount(), variantIsPresent, VariantShredder.shred(block, schema, variantIsPresent));
    }

    @Nullable
    private static long[] variantIsPresent(VariantBlock block)
    {
        if (!block.hasNull()) {
            return null;
        }
        long[] variantIsPresent = new long[wordsForBits(block.getPositionCount())];
        copyBits(block.getRawValueIsValid(), block.getRawOffset(), variantIsPresent, 0, block.getPositionCount());
        return variantIsPresent;
    }

    @Nullable
    private static long[] variantIsPresent(DictionaryBlock block)
    {
        if (!block.mayHaveNull()) {
            return null;
        }
        long[] variantIsPresent = new long[wordsForBits(block.getPositionCount())];
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (!block.isNull(position)) {
                Bitmap.set(variantIsPresent, 0, position);
            }
        }
        return variantIsPresent;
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
