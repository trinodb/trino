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

package io.trino.spi.block;

import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;

import java.util.ArrayList;
import java.util.List;

import static io.trino.spi.block.EncoderUtil.decodeValidityAsLongs;
import static io.trino.spi.block.EncoderUtil.encodeOffsets;
import static io.trino.spi.block.EncoderUtil.encodeValidityAsLongs;

public class VariantBlockEncoding
        implements BlockEncoding
{
    public static final String NAME = "VARIANT";

    private static final byte UNSHREDDED = 0;
    private static final byte SHREDDED = 1;

    private static final int UNTYPED_SCHEMA = 0;
    private static final int PRIMITIVE_SCHEMA = 1;
    private static final int OBJECT_SCHEMA = 2;
    private static final int ARRAY_SCHEMA = 3;
    private static final int HAS_UNTYPED_VALUE = 0b100;

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return VariantBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        VariantBlock variantBlock = (VariantBlock) block;

        if (variantBlock.isShredded()) {
            sliceOutput.writeByte(SHREDDED);
            sliceOutput.writeInt(variantBlock.getPositionCount());
            writeSchema(blockEncodingSerde, sliceOutput, variantBlock.getShreddingSchema());
            blockEncodingSerde.writeBlock(sliceOutput, variantBlock.getShreddedMetadata());
            writeNode(blockEncodingSerde, sliceOutput, variantBlock.getShreddedRoot());
            encodeValidityAsLongs(sliceOutput, variantBlock.getRawValueIsValid(), 0, variantBlock.getPositionCount());
            return;
        }

        sliceOutput.writeByte(UNSHREDDED);
        sliceOutput.appendInt(variantBlock.getPositionCount());

        blockEncodingSerde.writeBlock(sliceOutput, variantBlock.getMetadata());
        blockEncodingSerde.writeBlock(sliceOutput, variantBlock.getValues());

        encodeValidityAsLongs(sliceOutput, variantBlock.getRawValueIsValid(), variantBlock.getOffsetBase(), variantBlock.getPositionCount());
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        byte mode = sliceInput.readByte();
        int positionCount = sliceInput.readInt();

        if (mode == SHREDDED) {
            VariantShreddingSchema schema = readSchema(blockEncodingSerde, sliceInput);
            if (schema instanceof UntypedSchema) {
                throw new IllegalArgumentException("The root of a shredded variant must have typed values");
            }
            Block metadataBlock = blockEncodingSerde.readBlock(sliceInput);
            ShreddedVariantNode root = readNode(blockEncodingSerde, sliceInput, schema, positionCount);
            long[] valueIsValid = decodeValidityAsLongs(sliceInput, positionCount);
            return VariantBlock.createShreddedInternal(positionCount, valueIsValid, metadataBlock, schema, root);
        }
        if (mode != UNSHREDDED) {
            throw new IllegalArgumentException("Unknown variant block mode: " + mode);
        }

        Block metadataBlock = blockEncodingSerde.readBlock(sliceInput);
        Block valuesBlock = blockEncodingSerde.readBlock(sliceInput);

        long[] valueIsValid = decodeValidityAsLongs(sliceInput, positionCount);

        return VariantBlock.createInternal(0, positionCount, valueIsValid, metadataBlock, valuesBlock);
    }

    private static void writeSchema(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, VariantShreddingSchema schema)
    {
        int untypedValueFlag = schema.hasUntypedValue() ? HAS_UNTYPED_VALUE : 0;
        switch (schema) {
            case UntypedSchema _ -> sliceOutput.writeByte(UNTYPED_SCHEMA | untypedValueFlag);
            case PrimitiveSchema primitiveSchema -> {
                sliceOutput.writeByte(PRIMITIVE_SCHEMA | untypedValueFlag);
                blockEncodingSerde.writeType(sliceOutput, primitiveSchema.typedValueType());
            }
            case ObjectSchema objectSchema -> {
                sliceOutput.writeByte(OBJECT_SCHEMA | untypedValueFlag);
                sliceOutput.writeInt(objectSchema.fields().size());
                for (ObjectSchema.Field field : objectSchema.fields()) {
                    sliceOutput.writeInt(field.name().length());
                    sliceOutput.writeBytes(field.name());
                    writeSchema(blockEncodingSerde, sliceOutput, field.schema());
                }
            }
            case ArraySchema arraySchema -> {
                sliceOutput.writeByte(ARRAY_SCHEMA | untypedValueFlag);
                writeSchema(blockEncodingSerde, sliceOutput, arraySchema.elementSchema());
            }
        }
    }

    private static VariantShreddingSchema readSchema(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        byte kindAndFlags = sliceInput.readByte();
        boolean hasUntypedValue = (kindAndFlags & HAS_UNTYPED_VALUE) != 0;
        return switch (kindAndFlags & ~HAS_UNTYPED_VALUE) {
            case UNTYPED_SCHEMA -> {
                if (!hasUntypedValue) {
                    throw new IllegalArgumentException("Unknown variant shredding schema: " + kindAndFlags);
                }
                yield UntypedSchema.INSTANCE;
            }
            case PRIMITIVE_SCHEMA -> new PrimitiveSchema(blockEncodingSerde.readType(sliceInput), hasUntypedValue);
            case OBJECT_SCHEMA -> {
                int fieldCount = sliceInput.readInt();
                List<ObjectSchema.Field> fields = new ArrayList<>(fieldCount);
                for (int i = 0; i < fieldCount; i++) {
                    // Copy the name, because the schema can outlive the page it was read from
                    Slice name = sliceInput.readSlice(sliceInput.readInt()).copy();
                    fields.add(new ObjectSchema.Field(name, readSchema(blockEncodingSerde, sliceInput)));
                }
                yield new ObjectSchema(fields, hasUntypedValue);
            }
            case ARRAY_SCHEMA -> new ArraySchema(readSchema(blockEncodingSerde, sliceInput), hasUntypedValue);
            default -> throw new IllegalArgumentException("Unknown variant shredding schema: " + kindAndFlags);
        };
    }

    private static void writeNode(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, ShreddedVariantNode node)
    {
        sliceOutput.writeBoolean(node.getUntypedValues() != null);
        if (node.getUntypedValues() != null) {
            blockEncodingSerde.writeBlock(sliceOutput, node.getUntypedValues());
        }
        switch (node) {
            case UntypedNode _ -> {}
            case PrimitiveNode primitiveNode -> blockEncodingSerde.writeBlock(sliceOutput, primitiveNode.getTypedValues());
            case ObjectNode objectNode -> {
                encodeValidityAsLongs(sliceOutput, objectNode.getRawObjectIsPresent(), 0, objectNode.getPositionCount());
                for (int i = 0; i < objectNode.getFieldCount(); i++) {
                    writeNode(blockEncodingSerde, sliceOutput, objectNode.getFieldNode(i));
                }
            }
            case ArrayNode arrayNode -> {
                encodeValidityAsLongs(sliceOutput, arrayNode.getRawArrayIsPresent(), 0, arrayNode.getPositionCount());
                encodeOffsets(sliceOutput, arrayNode.getRawOffsets(), 0, arrayNode.getPositionCount());
                writeNode(blockEncodingSerde, sliceOutput, arrayNode.getElementNode());
            }
        }
    }

    private static ShreddedVariantNode readNode(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput, VariantShreddingSchema schema, int positionCount)
    {
        Block untypedValues = sliceInput.readBoolean() ? blockEncodingSerde.readBlock(sliceInput) : null;
        return switch (schema) {
            case UntypedSchema _ -> new UntypedNode(untypedValues);
            case PrimitiveSchema _ -> new PrimitiveNode(untypedValues, blockEncodingSerde.readBlock(sliceInput));
            case ObjectSchema objectSchema -> {
                long[] objectIsPresent = decodeValidityAsLongs(sliceInput, positionCount);
                ShreddedVariantNode[] fieldNodes = new ShreddedVariantNode[objectSchema.fields().size()];
                for (int i = 0; i < fieldNodes.length; i++) {
                    fieldNodes[i] = readNode(blockEncodingSerde, sliceInput, objectSchema.fields().get(i).schema(), positionCount);
                }
                yield new ObjectNode(positionCount, untypedValues, objectIsPresent, fieldNodes);
            }
            case ArraySchema arraySchema -> {
                long[] arrayIsPresent = decodeValidityAsLongs(sliceInput, positionCount);
                int[] offsets = new int[positionCount + 1];
                sliceInput.readInts(offsets);
                yield new ArrayNode(positionCount, untypedValues, arrayIsPresent, offsets, readNode(blockEncodingSerde, sliceInput, arraySchema.elementSchema(), offsets[positionCount]));
            }
        };
    }
}
