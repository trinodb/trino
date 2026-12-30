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
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.createVariantBlock;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.parquet.ParquetTestUtils.createParquetWriter;
import static io.trino.parquet.ParquetTestUtils.createVariantGroup;
import static io.trino.parquet.writer.ShreddedVariantSchemaConverter.shredVariantType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static java.util.stream.Collectors.joining;
import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestShreddedVariantColumnWriter
{
    @Test
    void testColumnsOfSameSchemaAreNotCopied()
    {
        List<Variant> values = IntStream.range(0, 10)
                .mapToObj(row -> Variant.ofObject(ImmutableMap.of(utf8Slice("name"), Variant.ofString("value" + row))))
                .toList();
        VariantShreddingSchema schema = objectSchema(false);
        VariantBlock shredded = shred(values, schema, true);

        // The reader keeps columns dictionary encoded
        int[] ids = IntStream.range(0, 100).map(row -> row % 10).toArray();
        ObjectNode root = (ObjectNode) shredded.getShreddedRoot();
        Block names = DictionaryBlock.create(ids.length, ((PrimitiveNode) root.getFieldNode(0)).getTypedValues(), ids);
        VariantBlock block = VariantBlock.createShredded(
                ids.length,
                DictionaryBlock.create(ids.length, shredded.getShreddedMetadata(), ids),
                schema,
                new ObjectNode(ids.length, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), names)}),
                Optional.empty());

        // The file always has a column for values that do not fit the type
        ShreddedVariantColumnWriter writer = createWriter();
        RowBlock columns = (RowBlock) writer.toColumns(block);
        assertThat(columns.getFieldBlock(0)).isSameAs(block.getShreddedMetadata());
        assertThat(((RowBlock) columns.getFieldBlock(2)).getFieldBlock(1)).isSameAs(names);

        // The columns of a dictionary are also used as they are, unless fewer than half of its rows are written
        int[] rows = IntStream.range(0, 50).toArray();
        RowBlock halfOfRows = (RowBlock) writer.toColumns(DictionaryBlock.create(50, block, rows)).getUnderlyingValueBlock();
        assertThat(halfOfRows.getFieldBlock(0)).isSameAs(block.getShreddedMetadata());
        RowBlock fewerRows = (RowBlock) writer.toColumns(DictionaryBlock.create(49, block, rows)).getUnderlyingValueBlock();
        assertThat(fewerRows.getPositionCount()).isEqualTo(49);
        assertNotConvertedAndConvert(block);
    }

    @Test
    void testMetadataOfShreddedVariants()
    {
        Slice complete = Metadata.of(ImmutableList.of(utf8Slice("name"))).toSlice();
        Slice incomplete = Metadata.of(ImmutableList.of(utf8Slice("other"))).toSlice();
        Variant object = Variant.ofObject(ImmutableMap.of(utf8Slice("name"), Variant.ofString("value")));
        Variant string = Variant.ofString("value");

        // Some engines leave out the names of shredded fields
        VariantBlock block = shreddedBlock(nCopies(3, object), RunLengthEncodedBlock.create(VARBINARY, incomplete, 3));
        assertThat(metadataNames(block)).containsExactly("other,name", "other,name", "other,name");

        Block dictionary = DictionaryBlock.create(4, metadataBlock(incomplete, complete), new int[] {0, 1, 1, 0});
        assertThat(metadataNames(shreddedBlock(ImmutableList.of(object, object, string, string), dictionary))).containsExactly("other,name", "name", "name", "other");
        // The dictionary can be larger than the block
        dictionary = DictionaryBlock.create(1, metadataBlock(incomplete, complete), new int[] {0});
        assertThat(metadataNames(shreddedBlock(ImmutableList.of(object), dictionary))).containsExactly("other,name");

        // A name is not needed if no row has the field
        Block metadata = metadataBlock(incomplete, incomplete);
        assertThat(toMetadataColumn(shreddedBlock(ImmutableList.of(string, string), metadata))).isSameAs(metadata);

        // The metadata of a null variant has no meaning, but the file must have a null
        assertThat(metadataNames(shreddedBlock(Arrays.asList(object, null, object), metadataBlock(complete, incomplete, incomplete)))).containsExactly("name", null, "other,name");
    }

    @Test
    void testRunLengthEncodedVariants()
    {
        Variant object = Variant.ofObject(ImmutableMap.of(utf8Slice("name"), Variant.ofString("value")));
        for (Block value : ImmutableList.of(shred(ImmutableList.of(object), objectSchema(true), true), createVariantBlock(ImmutableList.of(object)))) {
            Block columns = createWriter().toColumns(RunLengthEncodedBlock.create(value, 3));
            assertThat(columns).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(columns.getPositionCount()).isEqualTo(3);
            RowBlock typedValue = (RowBlock) ((RowBlock) columns.getUnderlyingValueBlock()).getFieldBlock(2);
            assertThat(VARCHAR.getSlice(typedValue.getFieldBlock(1), 0)).isEqualTo(utf8Slice("value"));
        }
    }

    @Test
    void testRejectsUnsupportedVariantTypes()
    {
        // Shredding schemas that do not have a valid Parquet type
        assertSchemaRejected(UntypedSchema.INSTANCE, "The root of a shredded variant must have typed values");
        assertSchemaRejected(new ObjectSchema(ImmutableList.of(), true), "The typed columns of an object must have a field");
        assertSchemaRejected(new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(wrappedBuffer((byte) 0xFF), UntypedSchema.INSTANCE)), true), "Field name is not valid UTF-8: \uFFFD");

        // A decimal stored as binary can be read, but the writer does not store decimals that way
        assertTypeRejected("required binary metadata; optional binary value; optional binary typed_value (DECIMAL(9, 2));", "Unsupported shredded variant: ");
        // The shredding specification does not allow INT96
        assertTypeRejected("required binary metadata; optional binary value; optional int96 typed_value;", "Invalid shredded variant: ");

        // Without typed values, the only columns are a required metadata and a required value
        assertTypeRejected("required binary metadata; optional binary value;", "VARIANT value field must be required when the variant is not shredded: optional binary value");
        assertTypeRejected("required binary metadata; required int32 value;", "VARIANT value field must be binary: required int32 value");
        assertTypeRejected("optional binary metadata; required binary value;", "VARIANT metadata field must be required: optional binary metadata");
        assertTypeRejected("required int32 metadata; required binary value;", "VARIANT metadata field must be binary: required int32 metadata");
        assertTypeRejected("required binary metadata; required binary value; optional binary other;", "VARIANT must only have the fields metadata and value when it is not shredded: ");
    }

    private static void assertSchemaRejected(VariantShreddingSchema schema, String expectedMessage)
    {
        assertThatThrownBy(() -> shredVariantType(createVariantGroup("v", OPTIONAL), schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(expectedMessage);
    }

    /// Asserts that a file with a variant of the given columns cannot be opened for writing.
    private static void assertTypeRejected(String columns, String expectedMessage)
    {
        MessageType schema = parseMessageType("message schema { optional group v (VARIANT(1)) { %s } }".formatted(columns));
        assertThatThrownBy(() -> createParquetWriter(new ByteArrayOutputStream(), ParquetWriterOptions.builder().build(), schema, ImmutableMap.of(), CompressionCodec.SNAPPY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith(expectedMessage);
    }

    /// Returns a shredded block that has the given metadata, where a null value is a SQL null.
    private static VariantBlock shreddedBlock(List<Variant> values, Block metadata)
    {
        VariantBlock block = shred(values, objectSchema(true), true);
        return VariantBlock.createShredded(values.size(), metadata, objectSchema(true), block.getShreddedRoot(), Optional.ofNullable(block.getRawValueIsValid()));
    }

    private static Block metadataBlock(Slice... values)
    {
        BlockBuilder builder = VARBINARY.createBlockBuilder(null, values.length);
        for (Slice value : values) {
            VARBINARY.writeSlice(builder, value);
        }
        return builder.build();
    }

    private static Block toMetadataColumn(VariantBlock block)
    {
        return ((RowBlock) createWriter().toColumns(block)).getFieldBlock(0);
    }

    /// Returns the names in the metadata column for each row, or null where the metadata is null.
    private static List<String> metadataNames(VariantBlock block)
    {
        Block column = toMetadataColumn(block);
        List<String> names = new ArrayList<>();
        for (int position = 0; position < column.getPositionCount(); position++) {
            if (column.isNull(position)) {
                names.add(null);
                continue;
            }
            Metadata metadata = Metadata.from(VARBINARY.getSlice(column, position));
            names.add(IntStream.range(0, metadata.dictionarySize())
                    .mapToObj(id -> metadata.get(id).toStringUtf8())
                    .collect(joining(",")));
        }
        return names;
    }

    private static ShreddedVariantColumnWriter createWriter()
    {
        return new ShreddedVariantColumnWriter(new StructColumnWriter(ImmutableList.of(), 1), objectSchema(true));
    }

    private static ObjectSchema objectSchema(boolean hasUntypedValue)
    {
        return new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("name"), new PrimitiveSchema(VARCHAR, hasUntypedValue))), hasUntypedValue);
    }
}
