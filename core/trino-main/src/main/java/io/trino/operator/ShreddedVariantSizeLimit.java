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

import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.variant.Metadata;
import jakarta.annotation.Nullable;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Decides whether a page of shredded variants can be converted to binary form at once. The binary form does not keep the encoding of
 * the columns, and every row that needs a field name its metadata lacks gets its own copy of the name. So a few long values or names
 * can make it much larger than the page.
 */
final class ShreddedVariantSizeLimit
{
    // The default for the largest page that the Parquet reader aims for (parquet.max-read-block-size). It applies separately to the
    // repeated values, the repeated metadata, and the added names, so the binary form of a small page takes at most about as much
    // memory as a few large pages.
    private static final long MAX_SIZE = 16 * 1024 * 1024;

    private ShreddedVariantSizeLimit() {}

    /**
     * Returns whether the repeated values, the repeated metadata, and the added names each stay within the limit when they are written
     * for every position. The metadata is only written if some row needs a name that its metadata lacks. Otherwise, the binary form uses
     * the metadata column as it is.
     */
    public static boolean isBinaryFormWithinLimit(VariantBlock block)
    {
        if (addRepeatedValuesSize(0, block.getShreddedRoot()) > MAX_SIZE) {
            return false;
        }
        Set<Slice> fieldNames = new HashSet<>();
        addFieldNames(fieldNames, block.getShreddingSchema());
        if (fieldNames.isEmpty()) {
            return true;
        }

        long metadataSize = addRepeatedValuesSize(0, block.getShreddedMetadata());
        if (metadataSize <= MAX_SIZE) {
            // start with upper bounds for the added names that do not read the metadata
            long fieldNamesSize = 0;
            for (Slice fieldName : fieldNames) {
                fieldNamesSize += sizeInMetadata(fieldName);
            }
            if (block.getPositionCount() * fieldNamesSize <= MAX_SIZE || isPresentNamesSizeWithinLimit(block)) {
                return true;
            }
        }
        // adding a single name writes the metadata of every position, so no name can be added when that is over the limit
        return isAddedNamesSizeWithinLimit(block, fieldNames, metadataSize <= MAX_SIZE ? MAX_SIZE : 0);
    }

    private static void addFieldNames(Set<Slice> fieldNames, VariantShreddingSchema schema)
    {
        switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> {}
            case ArraySchema arraySchema -> addFieldNames(fieldNames, arraySchema.elementSchema());
            case ObjectSchema objectSchema -> {
                for (ObjectSchema.Field field : objectSchema.fields()) {
                    fieldNames.add(field.name());
                    addFieldNames(fieldNames, field.schema());
                }
            }
        }
    }

    /**
     * Returns whether the names of the shredded fields that the rows have stay within the limit. Valid metadata has these names, so
     * they are rarely over the limit when it is not repeated.
     */
    private static boolean isPresentNamesSizeWithinLimit(VariantBlock block)
    {
        long size = 0;
        for (int position = 0; position < block.getPositionCount() && size <= MAX_SIZE; position++) {
            if (block.hasShreddedValue(position)) {
                size = addMissingNamesSize(size, Set.of(), block.getShreddingSchema(), block.getShreddedRoot(), position);
            }
        }
        return size <= MAX_SIZE;
    }

    /**
     * Returns whether the names that the rows need and their metadata lacks stay within the limit.
     */
    private static boolean isAddedNamesSizeWithinLimit(VariantBlock block, Set<Slice> fieldNames, long limit)
    {
        Block metadata = block.getShreddedMetadata();
        VariableWidthBlock entries = (VariableWidthBlock) metadata.getUnderlyingValueBlock();
        // Every row can have its own metadata entry with many names. Visit the rows in the order of their entries, to read each entry
        // once without keeping the names of more than one.
        long[] rowsByEntry = IntStream.range(0, block.getPositionCount())
                .filter(block::hasShreddedValue)
                .mapToLong(position -> ((long) metadata.getUnderlyingValuePosition(position) << Integer.SIZE) | position)
                .sorted()
                .toArray();
        long size = 0;
        int currentEntry = -1;
        Set<Slice> metadataNames = Set.of();
        for (long row : rowsByEntry) {
            int entry = (int) (row >> Integer.SIZE);
            if (entry != currentEntry) {
                metadataNames = findFieldNames(entries.getSlice(entry), fieldNames);
                currentEntry = entry;
            }
            if (metadataNames.size() < fieldNames.size()) {
                size = addMissingNamesSize(size, metadataNames, block.getShreddingSchema(), block.getShreddedRoot(), (int) row);
                if (size > limit) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns the field names that the metadata entry has.
     */
    private static Set<Slice> findFieldNames(Slice metadataEntry, Set<Slice> fieldNames)
    {
        Set<Slice> names = new HashSet<>();
        // an entry can have many names, so read them once instead of searching them for every field
        Metadata metadata = Metadata.from(metadataEntry);
        for (int id = 0; id < metadata.dictionarySize(); id++) {
            Slice name = metadata.get(id);
            if (fieldNames.contains(name)) {
                names.add(name);
            }
        }
        return names;
    }

    /**
     * Adds the size of the names of the shredded fields that the shredded value at the position has, at any depth, and its metadata
     * lacks. A name is counted again for every array element or nested object that has it, although it is added to the metadata once.
     * The result is not exact once it is over the limit, because counting stops there.
     */
    private static long addMissingNamesSize(long size, Set<Slice> metadataNames, VariantShreddingSchema schema, ShreddedVariantNode node, int position)
    {
        switch (node) {
            case UntypedNode _, PrimitiveNode _ -> {}
            case ArrayNode arrayNode -> {
                VariantShreddingSchema elementSchema = ((ArraySchema) schema).elementSchema();
                ShreddedVariantNode elementNode = arrayNode.getElementNode();
                int[] offsets = arrayNode.getRawOffsets();
                for (int element = offsets[position]; element < offsets[position + 1] && size <= MAX_SIZE; element++) {
                    if (elementNode.hasTypedValue(element)) {
                        size = addMissingNamesSize(size, metadataNames, elementSchema, elementNode, element);
                    }
                }
            }
            case ObjectNode objectNode -> {
                List<ObjectSchema.Field> fields = ((ObjectSchema) schema).fields();
                for (int i = 0; i < fields.size() && size <= MAX_SIZE; i++) {
                    ObjectSchema.Field field = fields.get(i);
                    ShreddedVariantNode fieldNode = objectNode.getFieldNode(i);
                    boolean hasTypedValue = fieldNode.hasTypedValue(position);
                    Block untypedValues = fieldNode.getUntypedValues();
                    if (!hasTypedValue && (untypedValues == null || untypedValues.isNull(position))) {
                        continue;
                    }
                    if (!metadataNames.contains(field.name())) {
                        size += sizeInMetadata(field.name());
                    }
                    if (hasTypedValue) {
                        size = addMissingNamesSize(size, metadataNames, field.schema(), fieldNode, position);
                    }
                }
            }
        }
        return size;
    }

    private static long sizeInMetadata(Slice name)
    {
        // the offset of a name takes at least one byte, so an empty name has a size too
        return name.length() + 1L;
    }

    /**
     * Adds the size that the values of encoded columns have when they are written for every position, because a few long ones can make
     * the binary form much larger than the page. The result is not exact once it is over the limit, because counting stops there.
     */
    private static long addRepeatedValuesSize(long size, ShreddedVariantNode node)
    {
        size = addRepeatedValuesSize(size, node.getUntypedValues());
        switch (node) {
            case UntypedNode _ -> {}
            case PrimitiveNode primitiveNode -> size = addRepeatedValuesSize(size, primitiveNode.getTypedValues());
            case ArrayNode arrayNode -> {
                // missing elements can take no space in the page, but each needs at least a header and an offset
                size += 2L * arrayNode.getElementNode().getPositionCount();
                size = addRepeatedValuesSize(size, arrayNode.getElementNode());
            }
            case ObjectNode objectNode -> {
                // the same is true for empty objects, and an array element can have many of them
                size += 2L * objectNode.getPositionCount();
                for (int i = 0; i < objectNode.getFieldCount(); i++) {
                    size = addRepeatedValuesSize(size, objectNode.getFieldNode(i));
                }
            }
        }
        return size;
    }

    private static long addRepeatedValuesSize(long size, @Nullable Block block)
    {
        if (block instanceof RunLengthEncodedBlock runLengthEncoded) {
            // the repetitions take no space in the page, so even a short value matters when an array has many equal elements
            return runLengthEncoded.hasNull() ? size : size + runLengthEncoded.getSizeInBytes();
        }
        // the ids of a dictionary already take about as much space in the page as the fixed-width values that they repeat
        if (block == null || block instanceof ValueBlock || !(block.getUnderlyingValueBlock() instanceof VariableWidthBlock values)) {
            return size;
        }
        // add the length at each position, because the average length of the dictionary entries says little when they are skewed
        for (int position = 0; position < block.getPositionCount() && size <= MAX_SIZE; position++) {
            int valuePosition = block.getUnderlyingValuePosition(position);
            if (!values.isNull(valuePosition)) {
                size += values.getSliceLength(valuePosition);
            }
        }
        return size;
    }
}
