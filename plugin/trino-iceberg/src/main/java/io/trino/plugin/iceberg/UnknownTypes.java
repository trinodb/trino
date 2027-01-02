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
package io.trino.plugin.iceberg;

import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static org.apache.iceberg.types.Type.TypeID.UNKNOWN;

final class UnknownTypes
{
    private UnknownTypes() {}

    static void validateSchema(Schema schema, int formatVersion)
    {
        if (formatVersion < 3 && containsUnknown(schema.asStruct())) {
            throw new TrinoException(NOT_SUPPORTED, "Iceberg UNKNOWN requires format version 3 or higher");
        }
        checkWriteSupported(schema);
    }

    static void checkWriteSupported(Schema schema)
    {
        if (!isWriteSupported(schema)) {
            throw new TrinoException(NOT_SUPPORTED, "Writing unknown type in array, map, or a table or row with only unknown type fields is not supported");
        }
    }

    static boolean isWriteSupported(Schema schema)
    {
        return isWriteSupported(schema.asStruct());
    }

    private static boolean isWriteSupported(org.apache.iceberg.types.Type type)
    {
        // Unknown fields are supported at the top level and inside structs, but not inside lists and maps.
        // At least one field must remain in each struct after removing unknown fields.
        return switch (type.typeId()) {
            case STRUCT -> {
                List<Types.NestedField> fields = type.asStructType().fields();
                yield fields.stream().anyMatch(field -> field.fieldId() != MetadataColumns.ROW_ID.fieldId() && field.type().typeId() != UNKNOWN) &&
                        fields.stream().allMatch(field -> isWriteSupported(field.type()));
            }
            case LIST -> !containsUnknown(type.asListType().elementType());
            case MAP -> !containsUnknown(type.asMapType().keyType()) && !containsUnknown(type.asMapType().valueType());
            default -> true;
        };
    }

    static boolean containsUnknown(org.apache.iceberg.types.Type type)
    {
        return switch (type.typeId()) {
            case UNKNOWN -> true;
            case STRUCT -> type.asStructType().fields().stream().anyMatch(field -> containsUnknown(field.type()));
            case LIST -> containsUnknown(type.asListType().elementType());
            case MAP -> containsUnknown(type.asMapType().keyType()) || containsUnknown(type.asMapType().valueType());
            default -> false;
        };
    }

    static Schema removeUnknown(Schema schema)
    {
        if (!containsUnknown(schema.asStruct())) {
            return schema;
        }
        return new Schema(removeUnknown(schema.asStruct()).fields());
    }

    private static Types.StructType removeUnknown(Types.StructType struct)
    {
        return Types.StructType.of(struct.fields().stream()
                .filter(field -> field.type().typeId() != UNKNOWN)
                .map(field -> {
                    org.apache.iceberg.types.Type type = field.type();
                    if (!(type instanceof Types.StructType nested)) {
                        return field;
                    }
                    return Types.NestedField.from(field)
                            .ofType(removeUnknown(nested))
                            .build();
                })
                .collect(toImmutableList()));
    }

    // Resolve retained channels and nested field positions once per writer schema.
    static final class Projection
    {
        private final int[] channels;
        private final Projection[] children;
        private final boolean hasNestedProjection;

        Projection(Types.StructType struct)
        {
            List<Types.NestedField> fields = struct.fields();
            channels = IntStream.range(0, fields.size())
                    .filter(index -> fields.get(index).type().typeId() != UNKNOWN)
                    .toArray();
            children = new Projection[channels.length];
            boolean nested = false;
            for (int i = 0; i < channels.length; i++) {
                if (fields.get(channels[i]).type() instanceof Types.StructType row && containsUnknown(row)) {
                    children[i] = new Projection(row);
                    nested = true;
                }
            }
            hasNestedProjection = nested;
        }

        Page project(Page page)
        {
            if (!hasNestedProjection) {
                return page.getColumns(channels);
            }
            Block[] blocks = new Block[channels.length];
            for (int i = 0; i < channels.length; i++) {
                Block block = page.getBlock(channels[i]);
                blocks[i] = children[i] == null ? block : children[i].projectRow(block);
            }
            return new Page(page.getPositionCount(), blocks);
        }

        private Block projectRow(Block block)
        {
            if (block instanceof DictionaryBlock dictionary) {
                return dictionary.createProjection(projectRow(dictionary.getDictionary()));
            }
            if (block instanceof RunLengthEncodedBlock rle) {
                return RunLengthEncodedBlock.create(projectRow(rle.getValue()), rle.getPositionCount());
            }
            RowBlock row = (RowBlock) block;
            Block[] fields = new Block[channels.length];
            for (int i = 0; i < channels.length; i++) {
                Block field = row.getFieldBlock(channels[i]);
                fields[i] = children[i] == null ? field : children[i].projectRow(field);
            }
            return row.createProjection(fields);
        }
    }
}
