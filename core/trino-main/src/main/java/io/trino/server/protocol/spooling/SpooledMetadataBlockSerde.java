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
package io.trino.server.protocol.spooling;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.trino.client.spooling.DataAttributes;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.json.JsonCodec.listJsonCodec;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;

/**
 * Page layout: row(
 *  0: VARCHAR    metadata
 *  1: VARBINARY  inline data
 *  2: VARCHAR    identifier
 *  3: VARCHAR    direct location
 *  4: VARCHAR    headers)
 */
public class SpooledMetadataBlockSerde
{
    private static final JsonCodec<Map<String, List<String>>> HEADERS_CODEC = mapJsonCodec(String.class, listJsonCodec(String.class));
    private static final JsonCodec<DataAttributes> ATTRIBUTES_CODEC = jsonCodec(DataAttributes.class);
    private static final Slice EMPTY_JSON_OBJECT = utf8Slice("{}");

    public static final RowType SPOOLING_METADATA_TYPE = RowType.from(List.of(
            new RowType.Field(Optional.empty(), VARCHAR),
            new RowType.Field(Optional.empty(), VARBINARY),
            new RowType.Field(Optional.empty(), VARCHAR),
            new RowType.Field(Optional.empty(), VARCHAR),
            new RowType.Field(Optional.empty(), VARCHAR)));

    private SpooledMetadataBlockSerde() {}

    public static Page serialize(SpooledMetadataBlock block)
    {
        return serialize(List.of(block));
    }

    public static Page serialize(List<SpooledMetadataBlock> blocks)
    {
        RowBlockBuilder rowBlockBuilder = SPOOLING_METADATA_TYPE.createBlockBuilder(null, blocks.size());

        for (SpooledMetadataBlock block : blocks) {
            rowBlockBuilder.buildEntry(rowEntryBuilder -> {
                VARCHAR.writeSlice(rowEntryBuilder.get(0), wrappedBuffer(ATTRIBUTES_CODEC.toJsonBytes(block.attributes())));
                switch (block) {
                    case SpooledMetadataBlock.Inlined inlined -> {
                        VARBINARY.writeSlice(rowEntryBuilder.get(1), inlined.data());
                        rowEntryBuilder.get(2).appendNull();
                        rowEntryBuilder.get(3).appendNull();
                        rowEntryBuilder.get(4).appendNull();
                    }
                    case SpooledMetadataBlock.Spooled spooled -> {
                        rowEntryBuilder.get(1).appendNull();
                        VARCHAR.writeSlice(rowEntryBuilder.get(2), spooled.identifier());
                        if (spooled.directUri().isPresent()) {
                            VARCHAR.writeSlice(rowEntryBuilder.get(3), utf8Slice(spooled.directUri().orElseThrow().toString()));
                        }
                        else {
                            rowEntryBuilder.get(3).appendNull();
                        }
                        VARCHAR.writeSlice(rowEntryBuilder.get(4), spooled.headers().isEmpty() ? EMPTY_JSON_OBJECT : wrappedBuffer(HEADERS_CODEC.toJsonBytes(spooled.headers())));
                    }
                }
            });
        }
        return new Page(rowBlockBuilder.build());
    }

    public static List<SpooledMetadataBlock> deserialize(Page page)
    {
        verify(page.getPositionCount() > 0, "Spooling metadata block must have at least single position");
        verify(page.getChannelCount() == 1, "Spooling metadata block must have a single channel");

        Block block = page.getBlock(0);
        ImmutableList.Builder<SpooledMetadataBlock> spooledMetadataBuilder = ImmutableList.builderWithExpectedSize(page.getPositionCount());
        for (int position = 0; position < page.getPositionCount(); position++) {
            SqlRow row = SPOOLING_METADATA_TYPE.getObject(block, position);
            int rawIndex = row.getRawIndex();
            DataAttributes dataAttributes = ATTRIBUTES_CODEC.fromJson(VARCHAR.getSlice(row.getRawFieldBlock(0), rawIndex));

            if (row.getRawFieldBlock(1).isNull(rawIndex)) {
                Slice headersSlice = VARCHAR.getSlice(row.getRawFieldBlock(4), rawIndex);
                spooledMetadataBuilder.add(new SpooledMetadataBlock.Spooled(
                        dataAttributes,
                        VARCHAR.getSlice(row.getRawFieldBlock(2), rawIndex),
                        extractDirectUri(row),
                        headersSlice.equals(EMPTY_JSON_OBJECT) ? ImmutableMap.of() : HEADERS_CODEC.fromJson(headersSlice)));
                continue;
            }

            spooledMetadataBuilder.add(new SpooledMetadataBlock.Inlined(dataAttributes, VARBINARY.getSlice(row.getRawFieldBlock(1), rawIndex)));
        }

        return spooledMetadataBuilder.build();
    }

    static int countSpooledSegments(Page page)
    {
        verify(page.getPositionCount() > 0, "Spooling metadata block must have at least single position");
        verify(page.getChannelCount() == 1, "Spooling metadata block must have a single channel");

        Block block = page.getBlock(0);
        int spooledCount = 0;
        for (int position = 0; position < page.getPositionCount(); position++) {
            SqlRow row = SPOOLING_METADATA_TYPE.getObject(block, position);
            if (row.getRawFieldBlock(1).isNull(row.getRawIndex())) {
                spooledCount++;
            }
        }
        return spooledCount;
    }

    private static Optional<URI> extractDirectUri(SqlRow row)
    {
        int rawIndex = row.getRawIndex();
        if (row.getRawFieldBlock(3).isNull(rawIndex)) {
            return Optional.empty();
        }
        return Optional.of(URI.create(VARCHAR.getSlice(row.getRawFieldBlock(3), rawIndex).toStringUtf8()));
    }
}
