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

import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.variant.Metadata;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

/// Makes sure that the metadata column holds the names of all shredded fields.
///
/// The specification requires every field name in the metadata, but some engines leave out the names of shredded fields.
/// Trino can read such files, and must not copy them as they are. This is only needed for blocks whose columns are copied,
/// because a variant that is decoded has all names.
final class ShreddedVariantMetadataCompleter
{
    @Nullable
    private VariantShreddingSchema schema;
    /// Index of every field name in the schema. Fields with the same name at different places share the index.
    private final Map<Slice, Integer> nameIndexes = new HashMap<>();

    /// Returns the metadata of a shredded block, where the metadata of a row that lacks a name is extended.
    ///
    /// The existing names keep their ids, because the untyped values refer to them.
    public Block completeMetadata(VariantBlock block)
    {
        if (block.getShreddingSchema() != schema) {
            schema = block.getShreddingSchema();
            nameIndexes.clear();
            addNames(schema);
        }
        Block metadata = block.getShreddedMetadata();
        if (nameIndexes.isEmpty()) {
            return metadata;
        }

        BitSet[] missingNames = findMissingNames(block, metadata);
        if (missingNames == null) {
            return metadata;
        }
        BitSet incompleteRows = new BitSet();
        findIncompleteRows(incompleteRows, missingNames, null, schema, block.getShreddedRoot(), block.hasNull() ? block.getRawValueIsValid() : null);
        if (incompleteRows.isEmpty()) {
            return metadata;
        }

        VariableWidthBlockBuilder builder = (VariableWidthBlockBuilder) VARBINARY.createBlockBuilder(null, metadata.getPositionCount());
        for (int position = 0; position < metadata.getPositionCount(); position++) {
            if (incompleteRows.get(position)) {
                // Reading the row adds the names that are missing
                builder.writeEntry(block.getVariant(position).metadata().toSlice());
            }
            else {
                builder.append(metadata.getUnderlyingValueBlock(), metadata.getUnderlyingValuePosition(position));
            }
        }
        return builder.build();
    }

    private void addNames(VariantShreddingSchema schema)
    {
        switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> {}
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> addNames(elementSchema);
            case ObjectSchema objectSchema -> {
                for (ObjectSchema.Field field : objectSchema.fields()) {
                    nameIndexes.putIfAbsent(field.name(), nameIndexes.size());
                    addNames(field.schema());
                }
            }
        }
    }

    /// Returns the schema names that the metadata of each row does not have, with null for a row that has all of them, or
    /// null if all rows have all names. A row does not need the names of fields that are missing in the row.
    @Nullable
    private BitSet[] findMissingNames(VariantBlock block, Block metadata)
    {
        if (metadata instanceof RunLengthEncodedBlock) {
            BitSet missing = metadata.isNull(0) ? new BitSet() : findMissingNames(VARBINARY.getSlice(metadata, 0));
            if (missing.isEmpty()) {
                return null;
            }
            BitSet[] missingNames = new BitSet[metadata.getPositionCount()];
            Arrays.fill(missingNames, missing);
            return missingNames;
        }

        // Rows normally share a few distinct metadata values
        Map<Slice, BitSet> missingByMetadata = new HashMap<>();
        BitSet[] missingByValuePosition = null;
        if (metadata instanceof DictionaryBlock) {
            missingByValuePosition = new BitSet[metadata.getUnderlyingValueBlock().getPositionCount()];
        }

        BitSet[] missingNames = null;
        for (int position = 0; position < metadata.getPositionCount(); position++) {
            if (block.isNull(position)) {
                continue;
            }
            int valuePosition = metadata.getUnderlyingValuePosition(position);
            BitSet missing = missingByValuePosition == null ? null : missingByValuePosition[valuePosition];
            if (missing == null) {
                missing = missingByMetadata.computeIfAbsent(VARBINARY.getSlice(metadata, position), this::findMissingNames);
                if (missingByValuePosition != null) {
                    missingByValuePosition[valuePosition] = missing;
                }
            }
            if (!missing.isEmpty()) {
                if (missingNames == null) {
                    missingNames = new BitSet[metadata.getPositionCount()];
                }
                missingNames[position] = missing;
            }
        }
        return missingNames;
    }

    private BitSet findMissingNames(Slice metadataSlice)
    {
        BitSet missing = new BitSet(nameIndexes.size());
        missing.set(0, nameIndexes.size());
        Metadata metadata = Metadata.from(metadataSlice);
        for (int id = 0; id < metadata.dictionarySize(); id++) {
            Integer index = nameIndexes.get(metadata.get(id));
            if (index != null) {
                missing.clear(index);
            }
        }
        return missing;
    }

    /// Adds the rows that have a value for a field whose name is missing.
    ///
    /// @param rows the row of each position, or null if they are the same
    /// @param parentIsPresent the positions where the parent has a typed value, or null if it has one at every position
    private void findIncompleteRows(
            BitSet incompleteRows,
            BitSet[] missingNames,
            @Nullable int[] rows,
            VariantShreddingSchema schema,
            ShreddedVariantNode node,
            @Nullable long[] parentIsPresent)
    {
        switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> {}
            case ObjectSchema objectSchema -> {
                ObjectNode objectNode = (ObjectNode) node;
                long[] objectIsPresent = objectNode.getRawObjectIsPresent() == null ? parentIsPresent : objectNode.getRawObjectIsPresent();
                for (int i = 0; i < objectNode.getFieldCount(); i++) {
                    ObjectSchema.Field field = objectSchema.fields().get(i);
                    ShreddedVariantNode fieldNode = objectNode.getFieldNode(i);
                    int nameIndex = nameIndexes.get(field.name());
                    for (int position = 0; position < node.getPositionCount(); position++) {
                        int row = rows == null ? position : rows[position];
                        if (missingNames[row] != null &&
                                missingNames[row].get(nameIndex) &&
                                (objectIsPresent == null || isSet(objectIsPresent, 0, position)) &&
                                hasValue(fieldNode, position)) {
                            incompleteRows.set(row);
                        }
                    }
                    findIncompleteRows(incompleteRows, missingNames, rows, field.schema(), fieldNode, objectIsPresent);
                }
            }
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> {
                if (!hasObject(elementSchema)) {
                    return;
                }
                ArrayNode arrayNode = (ArrayNode) node;
                int[] offsets = arrayNode.getRawOffsets();
                int[] elementRows = new int[arrayNode.getElementNode().getPositionCount()];
                for (int position = 0; position < node.getPositionCount(); position++) {
                    Arrays.fill(elementRows, offsets[position], offsets[position + 1], rows == null ? position : rows[position]);
                }
                findIncompleteRows(incompleteRows, missingNames, elementRows, elementSchema, arrayNode.getElementNode(), null);
            }
        }
    }

    private static boolean hasObject(VariantShreddingSchema schema)
    {
        return switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> false;
            case ObjectSchema _ -> true;
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> hasObject(elementSchema);
        };
    }

    private static boolean hasValue(ShreddedVariantNode node, int position)
    {
        Block untypedValues = node.getUntypedValues();
        return node.hasTypedValue(position) || (untypedValues != null && !untypedValues.isNull(position));
    }
}
