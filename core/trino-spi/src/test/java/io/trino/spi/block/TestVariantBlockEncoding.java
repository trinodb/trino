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

import io.airlift.slice.DynamicSliceOutput;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVariantBlockEncoding
        extends BaseBlockEncodingTest<Variant>
{
    @Override
    protected Type getType()
    {
        return VARIANT;
    }

    @Override
    protected void write(BlockBuilder blockBuilder, Variant value)
    {
        VARIANT.writeObject(blockBuilder, value);
    }

    @Override
    protected Variant randomValue(Random random)
    {
        return Variant.ofLong(random.nextLong());
    }

    @Test
    void testShreddedColumnsKeepTheirEncoding()
    {
        String red = "red".repeat(1000);
        String green = "green".repeat(1000);
        Block metadata = RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 4);
        Block dictionary = DictionaryBlock.create(4, createStringsBlock(red, green), new int[] {0, 1, 1, 0});
        Block runLength = RunLengthEncodedBlock.create(INTEGER, 7L, 4);
        ObjectSchema schema = new ObjectSchema(
                List.of(
                        new ObjectSchema.Field(utf8Slice("color"), new PrimitiveSchema(VARCHAR, true)),
                        new ObjectSchema.Field(utf8Slice("size"), new PrimitiveSchema(INTEGER, false))),
                true);
        ObjectNode root = new ObjectNode(4, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), dictionary), new PrimitiveNode(Optional.empty(), runLength)});
        VariantBlock block = VariantBlock.createShredded(4, metadata, schema, root, Optional.empty());

        // Regions and appended nulls treat the columns like the fields of a row block
        RowBlock rowBlock = RowBlock.fromFieldBlocks(4, new Block[] {metadata, dictionary, runLength});
        assertSameEncodings(block.getRegion(1, 3), rowBlock.getRegion(1, 3));
        assertSameEncodings(block.copyWithAppendedNull(), rowBlock.copyWithAppendedNull());

        TestingBlockEncodingSerde serde = new TestingBlockEncodingSerde();
        DynamicSliceOutput output = new DynamicSliceOutput(256);
        serde.writeBlock(output, block);
        VariantBlock actual = (VariantBlock) serde.readBlock(output.slice().getInput());

        assertThat(actual.getShreddingSchema()).isEqualTo(schema);
        assertThat(actual.getShreddedMetadata()).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(((PrimitiveNode) ((ObjectNode) actual.getShreddedRoot()).getFieldNode(1)).getTypedValues()).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(actual.getVariant(1).toObject()).isEqualTo(Map.of("color", green, "size", 7));
        // Dictionaries are flattened when they are read, but each entry must be written only once
        assertThat(output.size()).isBetween(red.length() + green.length(), red.length() + green.length() + 1000);
    }

    @Test
    void testShreddingSchemaEncoding()
    {
        // Containers that do not allow values in binary form
        PrimitiveSchema elementSchema = new PrimitiveSchema(INTEGER, true);
        ArraySchema arraySchema = new ArraySchema(elementSchema, false);
        ObjectSchema objectSchema = new ObjectSchema(List.of(new ObjectSchema.Field(utf8Slice("a"), arraySchema)), false);
        PrimitiveNode elements = new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(INTEGER, 7L, 2));
        ArrayNode arrayNode = new ArrayNode(1, Optional.empty(), Optional.empty(), new int[] {0, 2}, elements);
        Block metadata = RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 1);
        VariantBlock block = VariantBlock.createShredded(
                1,
                metadata,
                objectSchema,
                new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {arrayNode}),
                Optional.empty());

        TestingBlockEncodingSerde serde = new TestingBlockEncodingSerde();
        DynamicSliceOutput output = new DynamicSliceOutput(256);
        serde.writeBlock(output, block);
        VariantBlock actual = (VariantBlock) serde.readBlock(output.slice().getInput());
        assertThat(actual.getShreddingSchema()).isEqualTo(objectSchema);
        assertThat(actual.getVariant(0).toObject()).isEqualTo(Map.of("a", List.of(7, 7)));

        // The block mode, four bytes of the position count, and the first byte of the schema
        assertThatThrownBy(() -> new VariantBlockEncoding().readBlock(serde, wrappedBuffer(new byte[] {2, 0, 0, 0, 0}).getInput()))
                .hasMessage("Unknown variant block mode: 2");
        assertThatThrownBy(() -> new VariantBlockEncoding().readBlock(serde, wrappedBuffer(new byte[] {1, 0, 0, 0, 0, 8}).getInput()))
                .hasMessage("Unknown variant shredding schema: 8");
        assertThatThrownBy(() -> new VariantBlockEncoding().readBlock(serde, wrappedBuffer(new byte[] {1, 0, 0, 0, 0, 4}).getInput()))
                .hasMessage("The root of a shredded variant must have typed values");
    }

    private static void assertSameEncodings(VariantBlock shredded, RowBlock expected)
    {
        ObjectNode root = (ObjectNode) shredded.getShreddedRoot();
        assertThat(shredded.getShreddedMetadata()).hasSameClassAs(expected.getFieldBlock(0));
        assertThat(((PrimitiveNode) root.getFieldNode(0)).getTypedValues()).isInstanceOf(DictionaryBlock.class).hasSameClassAs(expected.getFieldBlock(1));
        assertThat(((PrimitiveNode) root.getFieldNode(1)).getTypedValues()).hasSameClassAs(expected.getFieldBlock(2));
    }

    private static Block createStringsBlock(String... values)
    {
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, values.length);
        for (String value : values) {
            VARCHAR.writeString(blockBuilder, value);
        }
        return blockBuilder.build();
    }
}
