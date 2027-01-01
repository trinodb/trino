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
package io.trino.server.protocol.arrow;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.protocol.OutputColumn;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRandomDictionaryBlock;
import static io.trino.block.BlockAssertions.createRandomRleBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IpAddressType.IPADDRESS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestArrowEncoder
{
    private static final int POSITIONS = 1000;

    /// Blocks reach the encoder as regions, dictionaries and repeated values, and nested in each other.
    @Test
    public void testBlocks()
            throws IOException
    {
        List<Type> types = List.of(
                BOOLEAN,
                TINYINT,
                SMALLINT,
                INTEGER,
                BIGINT,
                createDecimalType(18, 2),
                createDecimalType(38, 5),
                createTimestampType(3),
                createTimestampType(6),
                VARCHAR,
                createCharType(7),
                UUID,
                IPADDRESS,
                new MapType(VARCHAR, new ArrayType(BIGINT), new TypeOperators()));
        for (Type type : types) {
            for (float nullRate : List.of(0f, 0.3f, 1f)) {
                Block values = createRandomBlockForType(type, POSITIONS, nullRate);
                assertSameAsFlat(type, values);

                int[] offsets = new int[POSITIONS / 4 + 1];
                for (int i = 1; i < offsets.length; i++) {
                    offsets[i] = offsets[i - 1] + i % 8;
                }
                Block elements = createRandomDictionaryBlock(values, offsets[offsets.length - 1]);
                assertSameAsFlat(new ArrayType(type), ArrayBlock.fromElementBlock(offsets.length - 1, Optional.empty(), offsets, elements));

                Block[] fields = {createRandomDictionaryBlock(values, POSITIONS), createRandomRleBlock(values, POSITIONS)};
                assertSameAsFlat(rowType(field("first", type), field("second", type)), RowBlock.fromFieldBlocks(POSITIONS, fields));
            }
        }
    }

    private static void assertSameAsFlat(Type type, Block values)
            throws IOException
    {
        List<Block> blocks = List.of(
                values,
                values.getRegion(3, 130),
                values.getRegion(5, 0),
                createRandomDictionaryBlock(values, 100),
                createRandomDictionaryBlock(values, 3 * POSITIONS).getRegion(70, 1500),
                createRandomRleBlock(values, 300));
        List<List<Object>> expected = encode(type, blocks.stream().map(block -> flatten(type, block)).toList(), Compression.NONE);
        for (Compression compression : Compression.values()) {
            assertThat(encode(type, blocks, compression)).as("%s %s", type, compression).isEqualTo(expected);
        }
    }

    private static Block flatten(Type type, Block block)
    {
        BlockBuilder builder = type.createBlockBuilder(null, block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(i));
        }
        return builder.build();
    }

    private static List<List<Object>> encode(Type type, List<Block> blocks, Compression compression)
            throws IOException
    {
        ArrowEncoder encoder = new ArrowEncoder(TEST_SESSION, ImmutableList.of(new OutputColumn(0, "column", type)), new JsonMapper());
        DynamicSliceOutput output = new DynamicSliceOutput(0);
        encoder.encode(blocks.stream().map(Page::new).toList(), new ArrowBatch(compression, 0), output);
        return ArrowStreamReader.read(output.slice()).rows();
    }
}
