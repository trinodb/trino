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
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.assertNotConverted;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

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
                new ObjectNode(ids.length, null, null, new ShreddedVariantNode[] {new PrimitiveNode(null, names)}),
                Optional.empty());

        // The file always has a column for values that do not fit the type
        RowBlock columns = (RowBlock) new ShreddedVariantColumnWriter(new StructColumnWriter(ImmutableList.of(), 1), objectSchema(true)).toColumns(block);
        assertThat(columns.getFieldBlock(0)).isSameAs(block.getShreddedMetadata());
        assertThat(((RowBlock) columns.getFieldBlock(2)).getFieldBlock(1)).isSameAs(names);
        assertNotConverted(block);
    }

    private static ObjectSchema objectSchema(boolean hasUntypedValue)
    {
        return new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("name"), new PrimitiveSchema(VARCHAR, hasUntypedValue))), hasUntypedValue);
    }
}
